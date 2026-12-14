use crate::api::work::{self, Permission};
use crate::{
    Installed, Schema, catalogs,
    conn::opening::Opening,
    database::{self, Kind, Location},
    runtime::local,
    sys,
};
use dope_core::{
    driver::schedule::clock,
    executor::{boot, root},
};
use o3::mem::slot;
use std::{cell, marker, pin, task};

pub(in crate::engine) struct Vacant<'s>(&'s sys::Database);

impl<'s> Vacant<'s> {
    pub(in crate::engine) fn target(self) -> &'s sys::Database {
        self.0
    }
}

pub(in crate::engine) struct CatalogDb<'db>(&'db sys::Connection);

impl<'db> CatalogDb<'db> {
    pub(in crate::engine) fn connection(self) -> &'db sys::Connection {
        self.0
    }
}

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog, const DECLARED: bool> {
    Input {
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    },
    Active(Installation<'local, 'd, I>, Stage<'d>),
    Failing(Failing<'local, 'd, I>),
}

pub(crate) enum Stage<'sql> {
    Setup(Option<Opening>),
    Catalog(Phase<'sql>),
}

pub(crate) enum Phase<'sql> {
    Version(&'sql Schema<'sql>),
    Migrate(&'sql Schema<'sql>, sys::Commands<'sql>),
    Commands,
    Prepare(usize),
    Commit,
}

type Output<'local, 'd, I> = Result<Installed<'local, 'd, I>, crate::open::Error>;

pub(crate) struct Installation<'local, 'd: 'local, I: catalogs::Catalog> {
    owner: Installed<'local, 'd, I, true>,
    commands: sys::Commands<'d>,
    claim: work::Claim<'local, 'd, I>,
    primary: slot::Vacant<'local, crate::Error, (), slot::Tagged>,
}

impl<'local, 'd, I: catalogs::Catalog> Installation<'local, 'd, I> {
    fn acquire(
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    ) -> Result<(Self, sys::Lease<'local>, Opening), crate::open::Error> {
        let source = &local.get_ref().0;
        let work = &source.work;
        let (primary, report) = report.admit()?;
        let database::Input {
            location,
            options,
            commands,
        } = source
            .database
            .take()
            .ok_or(crate::open::Error::AlreadyStarted)?;
        let (opened, storage) = match &location {
            Location::File(path) => (sys::Connection::open(&path.0, options.flags()), Kind::File),
            Location::Memory => (
                sys::Connection::open(
                    c":memory:",
                    libsqlite3_sys::SQLITE_OPEN_READWRITE | libsqlite3_sys::SQLITE_OPEN_CREATE,
                ),
                Kind::Memory,
            ),
        };
        let db = opened?;
        let claim = work::Claim::admit(source, source.config.work.open.progress)?;
        db.progress(work);
        let native = sys::Database::install(Vacant(&source.connection), db);
        let owner = Installed {
            source,
            report: cell::Cell::from_mut(report),
            pinned: marker::PhantomPinned,
        };
        Ok((
            Self {
                owner,
                commands,
                claim,
                primary,
            },
            native,
            Opening::new(storage, options),
        ))
    }
}

pub(crate) struct Failing<'local, 'd: 'local, I: catalogs::Catalog> {
    owner: Installed<'local, 'd, I, true>,
    claim: work::Claim<'local, 'd, I>,
    primary: slot::Occupied<'local, crate::Error, (), slot::Tagged>,
}

impl<'local, 'd, I: catalogs::Catalog> Failing<'local, 'd, I> {
    fn new(install: Installation<'local, 'd, I>, error: crate::Error) -> Self {
        Self {
            owner: install.owner,
            claim: install.claim,
            primary: install.primary.insert(error),
        }
    }

    fn retire<const DECLARED: bool>(
        mut self,
        budget: root::Budget<'_, 'd>,
    ) -> boot::Poll<Open<'local, 'd, I, DECLARED>, Output<'local, 'd, I>> {
        let work = &self.owner.source.work;
        let mut slots = self.claim.slots();
        while slots.last().is_some_and(|last| last.retire(work) != 0) {
            if budget.try_continue().is_none() {
                drop(slots);
                return boot::Poll::Pending(Open::Failing(self));
            }
        }
        boot::Poll::Ready(Err(self.primary.take().0.into()))
    }
}

fn retry<'d, I: catalogs::Catalog>(
    error: sys::Failure,
    safe: bool,
    src: &crate::Storage<'d, I>,
    budget: root::Budget<'_, 'd>,
    now: clock::Moment<'d>,
) -> Result<(), crate::Error> {
    match error {
        sys::Failure::Native(fault) if safe && fault.is_busy() && src.work.has_budget() => {
            src.retry.defer(
                &src.config.work.open.contention,
                now,
                fault,
                budget.target().into(),
            )
        }
        error => Err(error.finish()),
    }
}

impl<'local, 'd, I: catalogs::Catalog, const DECLARED: bool> boot::Root<'d>
    for Open<'local, 'd, I, DECLARED>
{
    type Output = Output<'local, 'd, I>;

    fn poll(self, budget: root::Budget<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let now = budget.now();
        let atomic = const { I::SCHEMA.is_some() };
        if let Self::Active(install, _) = &self {
            match install.owner.source.retry.poll(now, budget.target().into()) {
                task::Poll::Pending => return boot::Poll::Pending(self),
                task::Poll::Ready(Err(error)) => {
                    if let Self::Active(install, Stage::Catalog(_)) = self {
                        return Failing::new(install, error).retire(budget);
                    }
                    return boot::Poll::Ready(Err(error.into()));
                }
                task::Poll::Ready(Ok(())) => {}
            }
        }
        let (mut install, native);
        let mut phase = 'catalog: {
            let mut opening = match self {
                Self::Input { local, report } => match Installation::acquire(local, report) {
                    Ok((owner, db, setup)) => {
                        install = owner;
                        native = db;
                        Some(setup)
                    }
                    Err(error) => return boot::Poll::Ready(Err(error)),
                },
                Self::Active(owner, stage) => {
                    install = owner;
                    native = match super::db(install.owner.source) {
                        Ok(db) => db,
                        Err(error) => return boot::Poll::Ready(Err(error.into())),
                    };
                    match stage {
                        Stage::Catalog(phase) => break 'catalog phase,
                        Stage::Setup(setup) => setup,
                    }
                }
                Self::Failing(failing) => return failing.retire(budget),
            };
            let src = install.owner.source;
            let work = &src.work;
            let error = 'attempt: {
                if let Some(setup) = &mut opening {
                    match setup.configure(&native, src, budget) {
                        Ok(task::Poll::Ready(())) => {}
                        Ok(task::Poll::Pending) => break 'attempt None,
                        Err(error) => break 'attempt Some(error),
                    }
                    native.authorizer(work);
                    opening = None;
                    if atomic && budget.try_continue().is_none() {
                        break 'attempt None;
                    }
                }
                if atomic {
                    let sql = if DECLARED {
                        sys::Sql::IMMEDIATE
                    } else {
                        sys::Sql::BEGIN
                    };
                    let _grant = work.grant(Permission::Control);
                    if let Err(error) = native.exec(work, sql) {
                        break 'attempt Some(error);
                    }
                }
                let phase = I::SCHEMA.map_or(Phase::Commands, Phase::Version);
                if budget.try_continue().is_none() {
                    return boot::Poll::Pending(Self::Active(install, Stage::Catalog(phase)));
                }
                break 'catalog phase;
            };
            if let Some(error) = error
                && let Err(error) = retry(error, true, src, budget, now)
            {
                return boot::Poll::Ready(Err(error.into()));
            }
            return boot::Poll::Pending(Self::Active(install, Stage::Setup(opening)));
        };
        let src = install.owner.source;
        let work = &src.work;
        let cfg = &src.config;
        let mut slots = install.claim.slots();
        loop {
            let outcome = match phase {
                Phase::Migrate(schema, ddl) => match ddl.split_first() {
                    Some((sql, rest)) => native
                        .execute(work, sql)
                        .map(|()| Phase::Migrate(schema, rest)),
                    None => {
                        let _grant = work.grant(Permission::Schema);
                        native.exec(work, schema.stamp()).map(|()| Phase::Commands)
                    }
                },
                Phase::Version(schema) => {
                    let _grant = work.grant(Permission::Schema);
                    match native.integer(work, Schema::READ) {
                        Ok(0) if DECLARED => Ok(Phase::Migrate(schema, schema.ddl)),
                        Ok(val) if val == i64::from(schema.version.get()) => Ok(Phase::Commands),
                        Ok(actual) => {
                            return boot::Poll::Ready(Err(
                                crate::open::Error::UnsupportedVersion { actual },
                            ));
                        }
                        Err(error) => Err(error),
                    }
                }
                Phase::Commands => {
                    let (result, rest) = match install.commands.split_first() {
                        Some((sql, rest)) => (native.execute(work, sql), rest),
                        None => (Ok(()), install.commands),
                    };
                    result.map(|()| {
                        if rest.is_empty() {
                            native.limit(
                                libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                                cfg.param_limit(),
                            );
                            Phase::Prepare(0)
                        } else {
                            install.commands = rest;
                            Phase::Commands
                        }
                    })
                }
                Phase::Prepare(mut used) => {
                    match slots.prepare(CatalogDb(&native), work, cfg, &mut used) {
                        Ok(true) if !atomic => break,
                        Ok(true) => Ok(Phase::Commit),
                        Ok(false) => Ok(Phase::Prepare(used)),
                        Err(error) => Err(error),
                    }
                }
                Phase::Commit => match work.charge::<1>().output(()).and_then(|()| {
                    slots
                        .control::<1>(work)
                        .map_err(|fault| sys::Failure::Native(fault.charged(work)))
                }) {
                    Ok(()) => break,
                    Err(error) => Err(error),
                },
            };
            match outcome {
                Ok(next) => phase = next,
                Err(error) => {
                    drop(slots);
                    let safe = !atomic
                        || matches!(phase, Phase::Version(_) | Phase::Prepare(_) | Phase::Commit);
                    match retry(error, safe, src, budget, now) {
                        Ok(()) => {
                            return boot::Poll::Pending(Self::Active(
                                install,
                                Stage::Catalog(phase),
                            ));
                        }
                        Err(error) => return Failing::new(install, error).retire(budget),
                    }
                }
            }
            if budget.try_continue().is_none() {
                drop(slots);
                return boot::Poll::Pending(Self::Active(install, Stage::Catalog(phase)));
            }
        }
        drop(slots);
        install.claim.finish();
        boot::Poll::Ready(Ok(super::ready(install.owner)))
    }
}
