mod open;
mod start;

pub(crate) use open::Open;
pub(crate) use start::{Installation, Start};

use crate::api::work::{self, Debt, Permission, Work};
use crate::{
    api::{Source, exec},
    catalogs,
    conn::{Borrow, Native, Transaction},
    row,
    runtime::local,
    sys,
};
use dope_core::dope_sys::{io::reactor::event::Report, table::token::host};
use dope_core::driver::{
    life::{self, finish},
    retained::flight::Arena,
    schedule, settings,
};
use dope_core::{
    client,
    executor::{self, task::Fiber},
    topology::lending,
};
use std::{convert::Infallible, marker, mem::ManuallyDrop, num, ops::ControlFlow, pin, ptr};

/// Exclusive access to this installed database.
#[repr(transparent)]
pub struct Connection<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog = catalogs::Empty> {
    app: client::Bound<'app, 'd, Installed<'local, 'd, I>, Native<'app, 'd, I>>,
}

impl<I: catalogs::Catalog> Drop for Connection<'_, '_, '_, I> {
    fn drop(&mut self) {
        let borrow = &self.app.source.borrow;
        borrow.set(match borrow.get() {
            Borrow::Vacant | Borrow::Borrowed => Borrow::Vacant,
            Borrow::Closed | Borrow::Closing => Borrow::Closed,
            state @ (Borrow::Released | Borrow::Retiring) => state,
        });
    }
}

/// Installed database application owned by one executor generation.
pub struct Installed<'local, 'd: 'local, I: catalogs::Catalog, const OPEN: bool = false> {
    source: &'local local::State<'d, I>,
    report: &'local mut crate::open::Completion,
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
        let (app, bound) = context.into_parts();
        let source = app.get_ref().source;
        let borrow = &source.borrow;
        match borrow.get() {
            Borrow::Vacant => {}
            Borrow::Borrowed => return Err(crate::Error::LocalConnectionBorrowed),
            Borrow::Closed | Borrow::Closing | Borrow::Released | Borrow::Retiring => {
                return Err(crate::Error::LocalConnectionClosed);
            }
        }
        borrow.set(Borrow::Borrowed);
        Ok(Connection {
            app: bound.bind(Native { source }),
        })
    }
}

impl<'d, I: catalogs::Catalog> executor::raw::Layout<'d> for Installed<'_, 'd, I> {
    type Scope = Infallible;
    type ParkPlan = ();
}

pub(in crate::engine) fn db<'s, I: catalogs::Catalog>(
    source: &'s local::State<'_, I>,
) -> Result<&'s sys::Connection, crate::Error> {
    // SAFETY: the installed source owns its native database until all client loans end.
    unsafe { &*source.connection.as_ptr() }
        .as_ref()
        .ok_or(crate::Error::LocalConnectionClosed)
}

pub(in crate::engine) fn cleanup<I: catalogs::Catalog>(
    source: &local::State<'_, I>,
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
        self.app.transaction()
    }

    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        // SAFETY: this connection grant exclusively owns the rows field. Native below
        // lends only the statements and retry slot; neither capability can reissue the other's loan.
        let storage = unsafe { &mut *self.app.source.buffers.rows.get() };
        (
            Native {
                source: self.app.source,
            },
            row::Arena::new(storage),
        )
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 0> for Connection<'_, '_, 'd, I> {
    type Catalog = I;

    fn sql(&self) -> exec::Sql<'_, 'd, I, 0> {
        self.app.sql()
    }
}

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        let work = &self.source.work;
        // SAFETY: all client loans have ended and this owner alone retires the connection.
        let mut claim = unsafe { work::Claim::seize(self.source) };
        claim.slots().retire_all::<false>(work);
        let db = self.source.connection.take();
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

type Reported = <Arena as host::raw::Drain>::Reported;

pub(in crate::engine) fn ready<'local, 'd, I: catalogs::Catalog>(
    owner: Installed<'local, 'd, I, true>,
) -> Installed<'local, 'd, I> {
    let owner = ManuallyDrop::new(owner);
    Installed {
        source: owner.source,
        // SAFETY: the consumed owner transfers the exclusive report exactly once.
        report: unsafe { ptr::read(&owner.report) },
        pinned: owner.pinned,
    }
}

// SAFETY: SQL/VFS finish synchronously. Only the retry alarm is asynchronous.
// State owns native resources and their lookaside backing until release and finish.
unsafe impl<'d, I: catalogs::Catalog> lending::raw::Resume<'d> for Installed<'_, 'd, I> {}

unsafe impl<'d, I: catalogs::Catalog> executor::raw::App<'d> for Installed<'_, 'd, I> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    unsafe fn released(app: pin::Pin<&mut Self>) {
        let borrow = &app.source.borrow;
        if !matches!(borrow.get(), Borrow::Released | Borrow::Retiring) {
            borrow.set(Borrow::Released);
        }
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let borrow = &app.source.borrow;
        borrow.set(match borrow.get() {
            Borrow::Vacant | Borrow::Closed => Borrow::Closed,
            Borrow::Borrowed | Borrow::Closing => Borrow::Closing,
            state @ (Borrow::Released | Borrow::Retiring) => state,
        });
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        if finish.is_forced() {
            let source = app.source;
            source.borrow.set(Borrow::Retiring);
            // SAFETY: Core ended all dependent clients before this terminal access, which first ends any scope they left.
            let mut claim = unsafe {
                work::Claim::seize(source).end();
                work::Claim::seize(source)
            };
            claim.slots().retire_all::<false>(&source.work);
        }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let source = app.source;
        match source.borrow.get() {
            Borrow::Released if STOP => ControlFlow::Break(()),
            Borrow::Retiring if STOP => {
                if source.statements.is_empty() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            }
            Borrow::Borrowed | Borrow::Closing | Borrow::Retiring => ControlFlow::Continue(()),
            _ if source.work.has_rollback() => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let source = app.source;
        let borrow = &source.borrow;
        if borrow.get().is_borrowed() {
            return;
        }
        let work = &source.work;
        loop {
            let state = borrow.get();
            if state == Borrow::Retiring {
                // SAFETY: no client loan exists and this turn exclusively retires the catalog.
                let mut claim = unsafe { work::Claim::seize(source) };
                let mut slots = claim.slots();
                let Some(last) = slots.last() else { break };
                if turn.next_step(driver.context()).is_none() {
                    break;
                }
                if last.retire(work) == 0 {
                    break;
                }
                continue;
            }
            let Debt::Owed(point) = work.debt.get() else {
                if state == Borrow::Released {
                    borrow.set(Borrow::Retiring);
                    continue;
                }
                break;
            };
            if turn.next_step(driver.context()).is_none() {
                break;
            }
            if let Err(error) = cleanup(source, point) {
                work.health.cleanup(error);
            }
        }
    }
}

fn progress(work: &Work, db: &sys::Connection) {
    unsafe {
        libsqlite3_sys::sqlite3_progress_handler(
            db.as_ptr(),
            crate::config::Budget::PROGRESS_INTERVAL,
            Some(tick),
            ptr::from_ref(work).cast_mut().cast(),
        );
    }
}

/// The admitted connection remains open until its exclusive owner drops.
/// The native setter only rejects an invalid handle; registration and
/// advisory statement expiration cannot allocate or invoke callbacks.
fn authorizer(work: &Work, db: &sys::Connection) {
    unsafe {
        libsqlite3_sys::sqlite3_set_authorizer(
            db.as_ptr(),
            Some(authorize),
            ptr::from_ref(work).cast_mut().cast(),
        );
    }
}

unsafe extern "C" fn tick(context: *mut std::ffi::c_void) -> std::ffi::c_int {
    let work = unsafe { &*context.cast::<Work>() };
    i32::from(work.tick().is_break())
}

unsafe extern "C" fn authorize(
    context: *mut std::ffi::c_void,
    action: std::ffi::c_int,
    first: *const std::ffi::c_char,
    second: *const std::ffi::c_char,
    database: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
) -> std::ffi::c_int {
    let work = unsafe { &*context.cast::<Work>() };
    let denied = match action {
        libsqlite3_sys::SQLITE_PRAGMA => {
            if !work.allows(Permission::Schema) || first.is_null() {
                true
            } else {
                let name = unsafe { std::ffi::CStr::from_ptr(first) }.to_bytes();
                !(name.eq_ignore_ascii_case(b"table_info")
                    || name.eq_ignore_ascii_case(b"user_version")
                        && (database.is_null()
                            || unsafe { std::ffi::CStr::from_ptr(database) }
                                .to_bytes()
                                .eq_ignore_ascii_case(b"main")))
            }
        }
        libsqlite3_sys::SQLITE_ATTACH
        | libsqlite3_sys::SQLITE_DETACH
        | libsqlite3_sys::SQLITE_CREATE_VTABLE
        | libsqlite3_sys::SQLITE_DROP_VTABLE => true,
        libsqlite3_sys::SQLITE_FUNCTION => {
            second.is_null()
                || unsafe { std::ffi::CStr::from_ptr(second) }
                    .to_bytes()
                    .eq_ignore_ascii_case(b"load_extension")
        }
        libsqlite3_sys::SQLITE_TRANSACTION | libsqlite3_sys::SQLITE_SAVEPOINT => {
            !work.allows(Permission::Control)
        }
        action => !(libsqlite3_sys::SQLITE_CREATE_INDEX..=libsqlite3_sys::SQLITE_RECURSIVE)
            .contains(&action),
    };
    if denied {
        libsqlite3_sys::SQLITE_DENY
    } else {
        libsqlite3_sys::SQLITE_OK
    }
}
