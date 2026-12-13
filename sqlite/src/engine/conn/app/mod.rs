mod open;
mod start;

pub(in crate::engine) use open::CatalogDb;
pub(crate) use open::Open;
pub(in crate::engine) use start::Vacant;
pub(crate) use start::{Installation, Start};

use crate::api::work::{self, Debt, Permission};
use crate::{
    api::{Source, exec},
    catalogs,
    conn::{Native, Storage, Transaction},
    row,
    runtime::local,
    sys,
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    life::{self, finish},
    schedule,
};
use dope_core::{
    client,
    executor::{self, session},
    ring::{Engine, Spec},
    topology::lending,
};
use dope_fiber::task::Fiber;
use o3::alloc::array;
use std::{cell, convert::Infallible, marker, mem::ManuallyDrop, num, ops::ControlFlow, pin};

type Access<'app, 'd, I> = array::raw::Loan<'app, local::Fields<'d, I>, Retired>;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Retired {
    Released,
    Retiring,
}

/// Exclusive access to this installed database.
#[repr(transparent)]
pub struct Connection<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog = catalogs::Empty> {
    app: client::Bound<'app, 'd, Installed<'local, 'd, I>, Access<'app, 'd, I>>,
}

/// Installed database application owned by one executor generation.
pub struct Installed<'local, 'd: 'local, I: catalogs::Catalog + 'd, const OPEN: bool = false> {
    source: &'local Storage<'d, I>,
    report: &'local cell::Cell<Option<(crate::Error, Option<crate::Error>)>>,
    pinned: marker::PhantomPinned,
}

impl<'local, 'd, I: catalogs::Catalog> client::Provider<'d> for Installed<'local, 'd, I> {
    type Client<'app>
        = Result<Connection<'app, 'local, 'd, I>, crate::Error>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        use array::raw::Access;

        let (app, bound) = context.into_parts();
        match app.get_ref().source.try_lend() {
            Ok(loan) => Ok(Connection {
                app: bound.bind(loan),
            }),
            Err(Access::Borrowed) => Err(crate::Error::LocalConnectionBorrowed),
            Err(_) => Err(crate::Error::LocalConnectionClosed),
        }
    }
}

pub(in crate::engine) fn db<'s, I: catalogs::Catalog>(
    source: &'s Storage<'_, I>,
) -> Result<sys::Lease<'s>, crate::Error> {
    source
        .connection
        .get()
        .ok_or(crate::Error::LocalConnectionClosed)
}

pub(crate) struct Close<'s>(&'s sys::Database);

impl<'s> Close<'s> {
    pub(crate) fn fallback<I: catalogs::Catalog>(state: &'s mut local::State<'_, I>) -> Self {
        Self(&state.0.connection)
    }

    pub(in crate::engine) fn target(self) -> &'s sys::Database {
        self.0
    }
}

pub(in crate::engine) fn cleanup<I: catalogs::Catalog>(
    source: &Storage<'_, I>,
    point: Option<num::NonZeroU32>,
) -> Result<(), crate::Error> {
    let work = &source.work;
    let quota = source.config.work.cleanup;
    let result = work::Claim::admit(source, quota).and_then(|mut claim| {
        let result = match point {
            None => work.native(claim.slots().control::<2>(work)),
            Some(depth) => db(source).and_then(|db| {
                db.control(work, sys::Control::Rewind(depth))
                    .and_then(|()| db.control(work, sys::Control::Release(depth)))
                    .map_err(sys::Failure::finish)
            }),
        };
        claim.end();
        result
    });
    if result.is_ok() {
        work.debt.set(Debt::None);
    } else {
        work.debt.set(Debt::Failed);
        work.health.fail();
    }
    result
}

impl<'d, I: catalogs::Catalog> Connection<'_, '_, 'd, I> {
    pub fn transaction(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Transaction<'_, 'd, I>, crate::Error>> {
        Native {
            source: self.app.source(),
        }
        .deferred()
    }

    pub(crate) fn rows(&mut self) -> array::raw::Region<'_> {
        self.app.region()
    }

    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        let native = Native {
            source: self.app.source(),
        };
        (native, row::Arena::new(self))
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 0> for Connection<'_, '_, 'd, I> {
    type Catalog = I;

    fn sql(&self) -> exec::Sql<'_, 'd, I, 0> {
        exec::Sql {
            source: self.app.source(),
            tx: exec::Tx::NONE,
        }
    }
}

pub(in crate::engine) struct Retirement<'s, 'd, I: catalogs::Catalog>(
    pub(in crate::engine) &'s Storage<'d, I>,
    (),
);

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        let work = &self.source.work;
        let mut claim = work::Claim::seize::<false>(Retirement(self.source, ()));
        claim.slots().retire_all::<false>(work);
        let db = sys::Database::take(Close(&self.source.connection));
        if OPEN {
            claim.end();
            if let Some(db) = &db
                && db.is_active()
            {
                let quota = self.source.config.work.cleanup;
                let cleanup = work::Claim::admit(self.source, quota).and_then(|claim| {
                    let grant = work.grant(Permission::Control);
                    let result = db.exec(work, sys::Sql::ROLLBACK);
                    drop(grant);
                    claim.end();
                    result.map_err(sys::Failure::finish)
                });
                if let Err(error) = cleanup {
                    work.health.fail();
                    work.health.cleanup(error);
                }
            }
        }
        self.source.retry.finish();
        drop(db);
        work.health.complete(self.report);
    }
}

type Reported = <Engine as Spec>::Reported;

pub(in crate::engine) fn ready<'local, 'd, I: catalogs::Catalog>(
    owner: Installed<'local, 'd, I, true>,
) -> Installed<'local, 'd, I> {
    let owner = ManuallyDrop::new(owner);
    Installed {
        source: owner.source,
        report: owner.report,
        pinned: owner.pinned,
    }
}

impl<'d, I: catalogs::Catalog> lending::Resume<'d> for Installed<'_, 'd, I> {}

impl<'d, I: catalogs::Catalog> executor::Observer<'d> for Installed<'_, 'd, I> {
    type Scope = Infallible;

    const COORDS: usize = 1;
    const PARK: bool = true;

    fn ended(app: executor::Stage<'_, 'd, Self, false>) {
        use array::raw::Access;

        let source = app.inspect().source;
        if !matches!(source.access(), Access::Retired(_)) {
            source.retire(Retired::Released);
        }
    }

    fn stopping(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        app.source.close();
    }

    fn finished(
        app: pin::Pin<&mut Self>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        if finish.is_forced() {
            let source = app.source;
            source.retire(Retired::Retiring);
            let mut claim = work::Claim::seize::<true>(Retirement(source, ()));
            claim.slots().retire_all::<false>(&source.work);
        }
    }

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        use array::raw::Access;

        let source = app.source;
        match source.access() {
            Access::Retired(Retired::Released) if STOP => ControlFlow::Break(()),
            Access::Retired(Retired::Retiring) if STOP => {
                if source.is_empty() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            }
            Access::Borrowed | Access::Closing | Access::Retired(Retired::Retiring) => {
                ControlFlow::Continue(())
            }
            _ if source.work.has_rollback() => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    }

    fn parked<'i>(
        app: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        _: session::Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        use array::raw::Access;

        let source = app.source;
        let work = &source.work;
        match source.access() {
            Access::Borrowed | Access::Closing => return,
            Access::Retired(Retired::Retiring) => {}
            state => {
                if let Debt::Owed(point) = work.debt.get() {
                    if turn.next_step(driver.context()).is_none() {
                        return;
                    }
                    if let Err(error) = cleanup(source, point) {
                        work.health.cleanup(error);
                    }
                }
                if state != Access::Retired(Retired::Released) {
                    return;
                }
                source.retire(Retired::Retiring);
            }
        }
        let mut claim = work::Claim::seize::<false>(Retirement(source, ()));
        let mut slots = claim.slots();
        while let Some(last) = slots.last() {
            if turn.next_step(driver.context()).is_none() || last.retire(work) == 0 {
                break;
            }
        }
    }
}
