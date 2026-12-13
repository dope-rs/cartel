use crate::api::work::{self, Permission};
use crate::{
    Installed, catalogs,
    conn::{app::open, opening::Opening},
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

pub(crate) enum Start<'local, 'd: 'local, I: catalogs::Catalog> {
    Input {
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    },
    Active(Installation<'local, 'd, I>, Option<Opening>),
}

pub(crate) struct Installation<'local, 'd: 'local, I: catalogs::Catalog> {
    pub(super) owner: Installed<'local, 'd, I, true>,
    pub(super) commands: sys::Commands<'d>,
    pub(super) claim: work::Claim<'local, 'd, I>,
    pub(super) primary: slot::Vacant<'local, crate::Error, (), slot::Tagged>,
}

impl<'local, 'd, I: catalogs::Catalog> Installation<'local, 'd, I> {
    fn acquire(
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    ) -> Result<(Self, Opening), crate::open::Error> {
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
        sys::Database::install(Vacant(&source.connection), db);
        let owner = crate::Installed {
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
            Opening::new(storage, options),
        ))
    }
}

impl<'local, 'd, I: catalogs::Catalog> Start<'local, 'd, I> {
    pub(super) fn advance(
        self,
        begin: Option<sys::Sql<'_>>,
        budget: root::Budget<'_, 'd>,
        now: clock::Moment<'d>,
    ) -> boot::Poll<Self, Result<Installation<'local, 'd, I>, crate::open::Error>> {
        let (install, mut opening) = match self {
            Self::Input { local, report } => match Installation::acquire(local, report) {
                Ok((install, opening)) => (install, Some(opening)),
                Err(error) => return boot::Poll::Ready(Err(error)),
            },
            Self::Active(install, opening) => {
                match install.owner.source.retry.poll(now, budget.target().into()) {
                    task::Poll::Pending => {
                        return boot::Poll::Pending(Self::Active(install, opening));
                    }
                    task::Poll::Ready(Err(error)) => return boot::Poll::Ready(Err(error.into())),
                    task::Poll::Ready(Ok(())) => {}
                }
                (install, opening)
            }
        };
        let source = install.owner.source;
        let work = &source.work;
        let native = match super::db(source) {
            Ok(native) => native,
            Err(error) => return boot::Poll::Ready(Err(error.into())),
        };
        let error = 'attempt: {
            if let Some(setup) = &mut opening {
                match setup.configure(&native, source, budget) {
                    Ok(task::Poll::Pending) => {
                        return boot::Poll::Pending(Self::Active(install, opening));
                    }
                    Ok(task::Poll::Ready(())) => {}
                    Err(error) => break 'attempt error,
                }
                native.authorizer(work);
                opening = None;
                if begin.is_some() && budget.try_continue().is_none() {
                    return boot::Poll::Pending(Self::Active(install, opening));
                }
            }
            if let Some(sql) = begin {
                let _grant = work.grant(Permission::Control);
                if let Err(error) = native.exec(work, sql) {
                    break 'attempt error;
                }
            }
            return boot::Poll::Ready(Ok(install));
        };
        match open::retry(error, true, source, budget, now) {
            Ok(()) => boot::Poll::Pending(Self::Active(install, opening)),
            Err(error) => boot::Poll::Ready(Err(error.into())),
        }
    }
}
