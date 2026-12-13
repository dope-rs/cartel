use crate::api::work::{self, Permission};
use crate::{Schema, catalogs, conn, sys};
use dope_core::{
    driver::schedule::clock,
    executor::{boot, root},
};
use o3::mem::slot;
use std::task;

pub(in crate::engine) struct CatalogDb<'db>(&'db sys::Connection);

impl<'db> CatalogDb<'db> {
    pub(in crate::engine) fn connection(self) -> &'db sys::Connection {
        self.0
    }
}

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog, const DECLARED: bool> {
    Starting(super::Start<'local, 'd, I>),
    Active(super::Installation<'local, 'd, I>, Phase<'d>),
    Failing(Failing<'local, 'd, I>),
}

pub(crate) enum Phase<'sql> {
    Version(&'sql Schema<'sql>),
    Migrate(&'sql Schema<'sql>, sys::Commands<'sql>),
    Commands,
    Prepare(usize),
    Commit,
}

type Output<'local, 'd, I> = Result<crate::Installed<'local, 'd, I>, crate::open::Error>;

pub(crate) struct Failing<'local, 'd: 'local, I: catalogs::Catalog> {
    owner: crate::Installed<'local, 'd, I, true>,
    claim: work::Claim<'local, 'd, I>,
    primary: slot::Occupied<'local, crate::Error, (), slot::Tagged>,
}

impl<'local, 'd, I: catalogs::Catalog> Failing<'local, 'd, I> {
    fn new(install: super::Installation<'local, 'd, I>, error: crate::Error) -> Self {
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

pub(super) fn retry<'d, I: catalogs::Catalog>(
    error: sys::Failure,
    safe: bool,
    source: &conn::Storage<'d, I>,
    budget: root::Budget<'_, 'd>,
    now: clock::Moment<'d>,
) -> Result<(), crate::Error> {
    match error {
        sys::Failure::Native(fault) if safe && fault.is_busy() && source.work.has_budget() => {
            source.retry.defer(
                &source.config.work.open.contention,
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

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let atomic = const { I::SCHEMA.is_some() };
        let (mut install, mut phase) = match self {
            Self::Starting(start) => {
                let install = match start.advance(
                    atomic.then_some(if DECLARED {
                        sys::Sql::IMMEDIATE
                    } else {
                        sys::Sql::BEGIN
                    }),
                    budget,
                    now,
                ) {
                    boot::Poll::Pending(start) => {
                        return boot::Poll::Pending(Self::Starting(start));
                    }
                    boot::Poll::Ready(Err(error)) => return boot::Poll::Ready(Err(error)),
                    boot::Poll::Ready(Ok(install)) => install,
                };
                let phase = I::SCHEMA.map_or(Phase::Commands, Phase::Version);
                if budget.try_continue().is_none() {
                    return boot::Poll::Pending(Self::Active(install, phase));
                }
                (install, phase)
            }
            Self::Active(install, phase) => {
                match install.owner.source.retry.poll(now, budget.target().into()) {
                    task::Poll::Pending => {
                        return boot::Poll::Pending(Self::Active(install, phase));
                    }
                    task::Poll::Ready(Ok(())) => (install, phase),
                    task::Poll::Ready(Err(error)) => {
                        return Failing::new(install, error).retire(budget);
                    }
                }
            }
            Self::Failing(failing) => return failing.retire(budget),
        };
        let source = install.owner.source;
        let work = &source.work;
        let config = &source.config;
        let native = match super::db(source) {
            Ok(native) => native,
            Err(error) => return boot::Poll::Ready(Err(error.into())),
        };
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
                        Ok(value) if value == i64::from(schema.version.get()) => {
                            Ok(Phase::Commands)
                        }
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
                                config.param_limit(),
                            );
                            Phase::Prepare(0)
                        } else {
                            install.commands = rest;
                            Phase::Commands
                        }
                    })
                }
                Phase::Prepare(mut used) => {
                    match slots.prepare(CatalogDb(&native), work, config, &mut used) {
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
                    match retry(error, safe, source, budget, now) {
                        Ok(()) => return boot::Poll::Pending(Self::Active(install, phase)),
                        Err(error) => return Failing::new(install, error).retire(budget),
                    }
                }
            }
            if budget.try_continue().is_none() {
                drop(slots);
                return boot::Poll::Pending(Self::Active(install, phase));
            }
        }
        drop(slots);
        install.claim.finish();
        boot::Poll::Ready(Ok(super::ready(install.owner)))
    }
}
