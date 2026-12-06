use crate::api::{Bind, stmt::owned, work::Permission};
use crate::{
    Installed, catalogs,
    conn::{
        self,
        opening::{Opening, Progress},
    },
    database, row,
    runtime::local,
    sys,
};
use dope_core::{
    driver::schedule::clock,
    executor::{boot, root},
};
use std::{marker, pin, ptr, task};

pub(crate) enum Start<'local, 'd: 'local, I: catalogs::Catalog> {
    Input {
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    },
    Active(Installation<'local, 'd, I>, Option<Opening>),
}

pub struct Installation<'local, 'd: 'local, I: catalogs::Catalog> {
    pub(super) owner: Installed<'local, 'd, I, true>,
    pub(super) db: ptr::NonNull<sys::Connection>,
    pub(super) commands: sys::Commands<'d>,
}

impl<'local, 'd, I: catalogs::Catalog> Installation<'local, 'd, I> {
    fn acquire(
        source: &'local local::State<'d, I>,
        report: &'local mut crate::open::Completion,
    ) -> Result<(Self, Opening), crate::open::Error> {
        let work = &source.work;
        let config = &source.settings.config;
        let report = report.admit()?;
        let database::Input {
            location,
            options,
            commands,
        } = source
            .database
            .take()
            .ok_or(crate::open::Error::AlreadyStarted)?;
        // SAFETY: successful Target consumption grants the sole native installation.
        let local = unsafe { &mut *source.execution.get() };
        let storage = location.kind();
        let opened = match &location {
            database::Location::File(path) => sys::Connection::open(&path.0, options.flags()),
            database::Location::Memory => sys::Connection::open(
                c":memory:",
                libsqlite3_sys::SQLITE_OPEN_READWRITE | libsqlite3_sys::SQLITE_OPEN_CREATE,
            ),
        };
        let db = match opened.and_then(|db| {
            work.admit(config.work.open.progress)?;
            Ok(db)
        }) {
            Ok(db) => db,
            Err(error) => {
                local.retry.finish();
                work.health.complete(report);
                return Err(crate::open::Error::Step(error));
            }
        };
        super::progress(work, &db);
        // SAFETY: the same consumed admission owns this vacant connection field.
        let db = ptr::NonNull::from(unsafe { &mut *source.connection.as_ptr() }.insert(db));
        let owner = crate::Installed {
            source,
            report,
            pinned: marker::PhantomPinned,
        };

        Ok((
            Self {
                owner,
                db,
                commands,
            },
            Opening::new(storage, options),
        ))
    }

    pub fn install(
        self,
    ) -> impl boot::Root<'d, Output = Result<Installed<'local, 'd, I>, crate::open::Error>> {
        use conn::ffi::open::{Open, Phase};

        Open::<I, false, true>::Active(self, Phase::Commands)
    }

    pub fn execute<P: Bind>(self, sql: &str, params: P) -> Result<Self, crate::Error> {
        let source = self.owner.source;
        let _scope = source.work.heap.enter();
        let _grant = source.work.grant(Permission::Schema);
        // SAFETY: the Installation retains and exclusively operates this connection.
        owned::execute(
            unsafe { self.db.as_ref() },
            &source.work,
            &source.settings.config,
            sql,
            params,
        )?;
        Ok(self)
    }

    pub fn integer(self, sql: &str) -> Result<(Self, i64), crate::Error> {
        let value = self
            .first::<i64>(sql)?
            .ok_or(crate::Error::QueryReturnedNoRows)?;
        Ok((self, value))
    }

    pub fn first_blob(self, sql: &str) -> Result<(Self, Option<Vec<u8>>), crate::Error> {
        let value = self.first::<Vec<u8>>(sql)?;
        Ok((self, value))
    }

    fn first<R: row::Owned>(&self, sql: &str) -> Result<Option<R>, crate::Error> {
        let source = self.owner.source;
        let _scope = source.work.heap.enter();
        let _grant = source.work.grant(Permission::Schema);
        // SAFETY: the native statement and its row borrow end before returning from this call.
        owned::first(
            unsafe { self.db.as_ref() },
            &source.work,
            &source.settings.config,
            sql,
        )
    }
}

impl<'local, 'd, I: catalogs::Catalog> Start<'local, 'd, I> {
    pub(super) fn source(&self) -> &'local local::State<'d, I> {
        match self {
            Self::Input { local, .. } => local.get_ref(),
            Self::Active(install, _) => install.owner.source,
        }
    }

    pub(super) fn advance(
        self,
        begin: Option<sys::Sql<'_>>,
        budget: root::Budget<'_, 'd>,
        now: clock::Moment<'d>,
    ) -> boot::Poll<Self, Result<Installation<'local, 'd, I>, crate::open::Error>> {
        use conn::ffi::open;

        let source = self.source();
        let work = &source.work;
        let (install, mut opening) = match self {
            Self::Input { report, .. } => match Installation::acquire(source, report) {
                Ok((install, opening)) => (install, Some(opening)),
                Err(error) => return boot::Poll::Ready(Err(error)),
            },
            Self::Active(install, opening) => {
                // SAFETY: this unpublished owner holds the sole retry slot.
                let retry = unsafe { &mut (*source.execution.get()).retry };
                match retry.poll(now, budget.target().into()) {
                    task::Poll::Pending => {
                        return boot::Poll::Pending(Self::Active(install, opening));
                    }
                    task::Poll::Ready(Err(error)) => return boot::Poll::Ready(Err(error.into())),
                    task::Poll::Ready(Ok(())) => {}
                }
                (install, opening)
            }
        };
        // SAFETY: the consumed startup capability owns the live database and retry slot.
        let native = unsafe { install.db.as_ref() };
        let retry = unsafe { &mut (*source.execution.get()).retry };
        loop {
            let next = if let Some(setup) = &mut opening {
                setup.advance(native, source)
            } else if let Some(begin) = begin {
                let _grant = work.grant(Permission::Control);
                native.exec(work, begin).map(|()| Progress::Ready)
            } else {
                return boot::Poll::Ready(Ok(install));
            };
            match next {
                Ok(Progress::Ready) => {
                    if opening.take().is_some() {
                        crate::conn::ffi::authorizer(work, native);
                        if begin.is_none() {
                            return boot::Poll::Ready(Ok(install));
                        }
                    } else {
                        return boot::Poll::Ready(Ok(install));
                    }
                }
                Ok(Progress::Pending) => {}
                Err(error) => match open::retry(
                    error,
                    true,
                    work,
                    retry,
                    &source.settings.config,
                    budget,
                    now,
                ) {
                    Ok(()) => break,
                    Err(error) => return boot::Poll::Ready(Err(error.into())),
                },
            }
            if budget.try_continue().is_none() {
                break;
            }
        }
        boot::Poll::Pending(Self::Active(install, opening))
    }
}

impl<'local, 'd, I: catalogs::Catalog> boot::Root<'d> for Start<'local, 'd, I> {
    type Output = Result<Installation<'local, 'd, I>, crate::open::Error>;
    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let _scope = self.source().work.heap.enter();
        self.advance(Some(sys::Sql::IMMEDIATE), budget, clock.now())
    }
}
