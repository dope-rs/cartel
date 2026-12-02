use crate::{
    api, catalogs,
    conn::{Borrow, Installed},
};
use api::stmt;
use dope_core::driver::{life, schedule, settings};
use dope_core::{executor, io, topology::lending};
use std::{convert::Infallible, marker, mem, ops::ControlFlow, pin, ptr};

impl<'local, 'd: 'local, I: catalogs::Catalog> Installed<'local, 'd, I, true> {
    pub(crate) fn ready(self) -> Installed<'local, 'd, I> {
        let source = self.source.as_ptr();
        // SAFETY: opening retained the sole admitted owner and no client has been published.
        unsafe {
            (*source).work.meter.finish();
            (&mut *(*source).retry.get()).finish();
        }
        let owned = mem::ManuallyDrop::new(self);
        Installed {
            source: owned.source,
            // SAFETY: ManuallyDrop retains the consumed owner; this is the sole report transfer.
            report: unsafe { ptr::read(&owned.report) },
            ownership: marker::PhantomData,
        }
    }
}

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        let source = self.source.as_ptr();
        // SAFETY: all client loans ended. Only these disjoint fields are projected.
        let (work, retry, local) = unsafe {
            (
                &(*source).work,
                &mut *(*source).retry.get(),
                (*source).local.get(),
            )
        };
        let _scope = work.heap.enter();
        unsafe { &mut (*local).statements }.retire_all::<false>(work);
        if OPEN {
            work.meter.finish();
        }
        retry.finish();
        // SAFETY: the complete prefix is finalized before native close.
        if let Some(db) = unsafe { &mut (*local).connection }.take() {
            drop(db);
        }
        work.health.complete(&mut self.report.errors);
    }
}

// SAFETY: SQL/VFS finish synchronously. Only the resident retry alarm is asynchronous.
// State owns native resources and allocator backing until release and finish.
unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> lending::raw::Resume<'d>
    for Installed<'local, 'd, I>
{
}

impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::Layout<'d>
    for Installed<'local, 'd, I>
{
    type Scope = Infallible;
    type ParkPlan = ();
}

unsafe impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::App<'d>
    for Installed<'local, 'd, I>
{
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    unsafe fn released(app: pin::Pin<&mut Self>) {
        let source = app.as_ref().get_ref().source.as_ptr();
        // SAFETY: Core ended all client access, including forgotten guards.
        let borrow = unsafe { &(*source).borrow };
        if !matches!(borrow.get(), Borrow::Released | Borrow::Retiring) {
            borrow.set(Borrow::Released);
        }
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let source = app.as_ref().get_ref().source.as_ptr();
        // SAFETY: this independently shared Cell does not borrow active execution fields.
        let borrow = unsafe { &(*source).borrow };
        borrow.set(borrow.get().stopped());
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        if finish.is_forced() {
            let source = app.as_ref().get_ref().source.as_ptr();
            // SAFETY: Core ended all dependent clients before this terminal access.
            unsafe {
                (*source).borrow.set(Borrow::Retiring);
                (*source).work.reset();
                let _scope = (*source).work.heap.enter();
                (&mut (*(*source).local.get()).statements).retire_all::<false>(&(*source).work);
            }
        }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let source = app.get_ref().source.as_ptr();
        // SAFETY: borrow admission below excludes access to active client fields.
        let (borrow, work) = unsafe { ((*source).borrow.get(), &(*source).work) };
        if borrow.is_borrowed() {
            return ControlFlow::Continue(());
        }
        match borrow {
            Borrow::Released if STOP => ControlFlow::Break(()),
            Borrow::Retiring => {
                let inventory = unsafe { &(*(*source).local.get()).statements }.inventory();
                match inventory {
                    stmt::Inventory::Populated if STOP => ControlFlow::Break(()),
                    _ => ControlFlow::Continue(()),
                }
            }
            _ if work.pending() => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let source = app.as_ref().get_ref().source.as_ptr();
        let borrow = unsafe { &(*source).borrow };
        if borrow.get().is_borrowed() {
            return;
        }
        // SAFETY: no client loans exist and park excludes reentry; Work is disjoint.
        let (work, config, statements) = unsafe {
            (
                &(*source).work,
                &(*source).config,
                &mut (*(*source).local.get()).statements,
            )
        };
        loop {
            match borrow.get() {
                Borrow::Retiring => {
                    if matches!(statements.inventory(), stmt::Inventory::Empty)
                        || turn.next_step(driver.context()).is_none()
                    {
                        break;
                    }
                    let _scope = work.heap.enter();
                    statements.retire_one(work);
                    continue;
                }
                Borrow::Released if !work.pending() => {
                    borrow.set(Borrow::Retiring);
                    continue;
                }
                _ => {}
            }
            if !work.pending() || turn.next_step(driver.context()).is_none() {
                break;
            }
            let _scope = work.heap.enter();
            if let Err(error) = work.cleanup(statements.controls(), config.work.cleanup) {
                work.health.cleanup(error);
            }
        }
    }
}
