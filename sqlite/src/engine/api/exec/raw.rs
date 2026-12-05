use crate::{
    api::{exec::active, stmt},
    catalogs, config,
    conn::{Borrow, Installed, Native},
    retry, sys,
};
use dope_core::dope_sys::{io::reactor::event::Report, table::token::host};
use dope_core::driver::{
    life::{self, finish},
    retained::flight::Arena,
    schedule, settings,
};
use dope_core::{executor, topology::lending};
use std::{mem::ManuallyDrop, ops::ControlFlow, pin, ptr};
use stmt::control::Control;

pub(super) fn execution<'grant, 'd, I: catalogs::Catalog, const N: usize>(
    native: &'grant mut Native<'_, 'd, I, N>,
) -> (&'grant mut retry::Slot<'d>, &'grant mut stmt::Storage<I>) {
    let source = native.source;
    // SAFETY: this exclusive grant retains the retry slot and catalog. The separate
    // row arena and the native statement allocation are outside both projections.
    unsafe {
        (
            &mut *source.retry.get(),
            &mut (*source.local.get()).statements,
        )
    }
}

pub(in crate::engine) fn transaction<I: catalogs::Catalog>(
    native: &mut Native<'_, '_, I>,
) -> sys::Tx {
    let (_, slots) = execution(native);
    slots.select::<Control<1>>().transaction()
}

pub trait Output: Sized {
    const COLUMNS: Option<usize>;
    type Row;
    type Input;
    type Result;

    fn start(input: Self::Input, config: &config::Config) -> Result<Self, crate::Error>;

    /// # Safety
    /// The statement is positioned on its admitted row. On error, the state may only be dropped.
    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error>;

    /// # Safety
    /// Every preceding row succeeded and the result state remains initialized.
    unsafe fn finish(self) -> Result<Self::Result, crate::Error>;
}

type Reported = <Arena as host::raw::Drain>::Reported;

pub(in crate::engine) fn ready<'local, 'd, I: catalogs::Catalog>(
    owner: Installed<'local, 'd, I, true>,
) -> Installed<'local, 'd, I> {
    // SAFETY: opening owns the retry slot until its completed catalog is published.
    let retry = unsafe { &mut *owner.source.retry.get() };
    active::finish(&owner.source.work, retry);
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
unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> lending::raw::Resume<'d>
    for Installed<'local, 'd, I>
{
}

unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::App<'d>
    for Installed<'local, 'd, I>
{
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
            source.work.meter.reset();
            let _scope = source.work.heap.enter();
            // SAFETY: Core ended all dependent clients before this terminal access.
            unsafe { &mut (*source.local.get()).statements }.retire_all::<false>(&source.work);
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
                match unsafe { &(*source.local.get()).statements }.inventory() {
                    stmt::Inventory::Populated => ControlFlow::Break(()),
                    stmt::Inventory::Empty => ControlFlow::Continue(()),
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
        let slots = unsafe { &mut (*source.local.get()).statements };
        loop {
            let state = borrow.get();
            if state == Borrow::Retiring {
                if matches!(slots.inventory(), stmt::Inventory::Empty)
                    || turn.next_step(driver.context()).is_none()
                {
                    break;
                }
                let _scope = work.heap.enter();
                slots.retire_one(work);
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
