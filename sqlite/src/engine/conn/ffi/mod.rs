mod open;
mod start;

pub(crate) use open::Open;
pub use start::Installation;
pub(crate) use start::Start;

use crate::api::work::{Permission, Work};
use crate::{
    api::{exec, stmt},
    catalogs,
    conn::{Borrow, Native},
    retry, row,
    runtime::local,
    sys,
};
use dope_core::dope_sys::{io::reactor::event::Report, table::token::host};
use dope_core::driver::{
    life::{self, finish},
    retained::flight::Arena,
    schedule, settings,
};
use dope_core::{client, executor, topology::lending};
use std::{convert::Infallible, marker, mem::ManuallyDrop, ops::ControlFlow, pin, ptr};
use stmt::control::Control;

/// Exclusive access to this installed database.
#[repr(transparent)]
pub struct Connection<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog = catalogs::Empty> {
    app: client::Bound<'app, 'd, Installed<'local, 'd, I>, &'local local::State<'d, I>>,
}

impl<I: catalogs::Catalog> Drop for Connection<'_, '_, '_, I> {
    fn drop(&mut self) {
        let borrow = &self.app.borrow;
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
            app: bound.bind(source),
        })
    }
}

impl<'d, I: catalogs::Catalog> executor::raw::Layout<'d> for Installed<'_, 'd, I> {
    type Scope = Infallible;
    type ParkPlan = ();
}

pub(in crate::engine) fn execution<'grant, 'd, I: catalogs::Catalog, const N: usize>(
    native: &'grant mut Native<'_, 'd, I, N>,
) -> (
    &'grant mut retry::Slot<'d>,
    &'grant mut stmt::raw::Storage<I>,
) {
    // SAFETY: this grant excludes other execution and the row loan is independent.
    let local = unsafe { &mut *native.source.execution.get() };
    (&mut local.retry, &mut local.statements)
}

pub(in crate::engine) fn transaction<I: catalogs::Catalog>(
    native: &mut Native<'_, '_, I>,
) -> sys::Tx {
    let (_, slots) = execution(native);
    slots.select::<Control<1>>().transaction()
}

impl<'d, I: catalogs::Catalog> Connection<'_, '_, 'd, I> {
    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        let source = *self.app;
        // SAFETY: this connection grant exclusively owns the rows field. Native below
        // lends only the statements and retry slot; neither capability can reissue the other's loan.
        let storage = unsafe { &mut *source.rows.get() };
        (
            Native {
                source,
                transaction: exec::Tx::NONE,
                ownership: marker::PhantomData,
            },
            row::Arena::new(storage),
        )
    }
}

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        let work = &self.source.work;
        // SAFETY: all client loans have ended and this owner alone retires the connection.
        let local = unsafe { &mut *self.source.execution.get() };
        let _scope = work.heap.enter();
        local.statements.retire_all::<false>(work);
        let db = self.source.connection.take();
        if OPEN {
            work.end();
            if let Some(db) = &db
                // SAFETY: this sole opening owner retains the live native database.
                && unsafe { libsqlite3_sys::sqlite3_get_autocommit(db.as_ptr()) } == 0
            {
                let cleanup = work
                    .begin(self.source.settings.config.work.cleanup)
                    .and_then(|()| {
                        let _grant = work.grant(Permission::Control);
                        db.exec(work, sys::Sql::ROLLBACK)
                            .map_err(sys::Failure::finish)
                    });
                if let Err(error) = cleanup {
                    work.health.fail();
                    work.health.cleanup(error);
                }
                work.end();
            }
        }
        local.retry.finish();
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

// SAFETY: SQL/VFS finish synchronously. Only the resident retry alarm is asynchronous.
// State owns native resources and allocator backing until release and finish.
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
            source.work.end();
            let _scope = source.work.heap.enter();
            // SAFETY: Core ended all dependent clients before this terminal access.
            unsafe { &mut *source.execution.get() }
                .statements
                .retire_all::<false>(&source.work);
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
                // SAFETY: retirement excludes active clients and statement writes in this call.
                if unsafe { &(*source.execution.get()).statements }.is_empty() {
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
        // SAFETY: no client loan exists and park excludes reentry.
        let slots = unsafe { &mut (*source.execution.get()).statements };
        loop {
            let state = borrow.get();
            if state == Borrow::Retiring {
                let Some(last) = slots.last() else { break };
                if turn.next_step(driver.context()).is_none() {
                    break;
                }
                let _scope = work.heap.enter();
                if last.retire(work) == 0 {
                    break;
                }
                continue;
            }
            if !work.has_rollback() {
                if state == Borrow::Released {
                    borrow.set(Borrow::Retiring);
                    continue;
                }
                break;
            }
            if turn.next_step(driver.context()).is_none() {
                break;
            }
            let _scope = work.heap.enter();
            if let Err(error) = work.cleanup(slots, source.settings.config.work.cleanup) {
                work.health.cleanup(error);
            }
        }
    }
}

pub(crate) fn close<I: catalogs::Catalog>(
    db: sys::Connection,
    work: &Work,
    slots: &mut stmt::raw::Storage<I>,
) {
    let _scope = work.heap.enter();
    progress(work, &db);
    authorizer(work, &db);
    slots.retire_all::<true>(work);
    drop(db);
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
