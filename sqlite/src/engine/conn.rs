use crate::{
    api::{self, Source, exec, stmt},
    catalogs, open, retry, row,
    runtime::{local, slot},
    sys,
};
use dope_core::dope_sys::{io::reactor::event::Report, table::token::host};
use dope_core::driver::{
    life::{self, finish},
    retained::flight::Arena,
    schedule, settings,
};
use dope_core::executor::task::Fiber;
use dope_core::{client, executor, topology::lending};
use std::{cell, convert::Infallible, marker, mem, ops::ControlFlow, pin, ptr};
use stmt::control::Control;

type Reported = <Arena as host::raw::Drain>::Reported;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Borrow {
    Vacant,
    Borrowed,
    Closed,
    Closing,
    Released,
    Retiring,
}

impl Borrow {
    pub(crate) const fn is_borrowed(self) -> bool {
        matches!(self, Self::Borrowed | Self::Closing)
    }
}

/// Exclusive access to this installed database.
#[repr(transparent)]
pub struct Connection<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog = catalogs::Empty> {
    app: client::Bound<'app, 'd, Installed<'local, 'd, I>, ptr::NonNull<local::State<'d, I>>>,
}

impl<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog> Connection<'app, 'local, 'd, I> {
    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        let source = *self.app;
        // SAFETY: this connection grant exclusively owns the rows field. Native below
        // grants only Local/retry; neither capability can reissue the other's loan.
        let storage = unsafe { &mut *(*source.as_ptr()).rows.get() };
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

impl<I: catalogs::Catalog> Drop for Connection<'_, '_, '_, I> {
    fn drop(&mut self) {
        let source = *self.app;
        // SAFETY: all grants issued by this connection ended; State remains pinned.
        let borrow = unsafe { &(*source.as_ptr()).borrow };
        borrow.set(match borrow.get() {
            Borrow::Vacant | Borrow::Borrowed => Borrow::Vacant,
            Borrow::Closed | Borrow::Closing => Borrow::Closed,
            state @ (Borrow::Released | Borrow::Retiring) => state,
        });
    }
}

/// Statement and retry authority, independent of retained row backing.
pub struct Native<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty, const N: usize = 0> {
    pub(crate) source: ptr::NonNull<local::State<'d, I>>,
    pub(crate) transaction: exec::Tx<'call, N>,
    ownership: marker::PhantomData<(&'call mut slot::Local<I>, &'call mut retry::Slot<'d>)>,
}

/// A transaction capability whose native calls cannot outlive it.
pub struct Transaction<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    native: Native<'call, 'd, I>,
    failed: cell::Cell<Option<sys::Fault>>,
}

impl<'d, I: catalogs::Catalog, const N: usize> Source<'d, N> for Native<'_, 'd, I, N> {
    type Catalog = I;

    fn native<'call>(&'call mut self) -> Native<'call, 'd, I, N>
    where
        'd: 'call,
    {
        Native {
            source: self.source,
            transaction: self.transaction,
            ownership: marker::PhantomData,
        }
    }
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Native<'call, 'd, I> {
    fn with_tx<'query, const N: usize>(
        &'query mut self,
        tx: exec::Tx<'query, N>,
    ) -> Native<'query, 'd, I, N> {
        Native {
            source: self.source,
            transaction: tx,
            ownership: marker::PhantomData,
        }
    }

    fn tx_state(&mut self) -> sys::Tx {
        // SAFETY: this native grant owns the fully prepared catalog's statement field.
        let slots = unsafe { &mut (*(*self.source.as_ptr()).local.get()).statements };
        slots.select::<Control<1>>().transaction()
    }

    pub fn transaction(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Transaction<'_, 'd, I>, crate::Error>> + use<'_, 'call, 'd, I>
    {
        let mut native = self.native();
        dope_fiber::fiber!('d => async move {
            native.control::<0, 0>(exec::Tx::NONE).await?;
            Ok(Transaction { native, failed: cell::Cell::new(None) })
        })
    }

    fn control<'query, const SLOT: usize, const N: usize>(
        &'query mut self,
        tx: exec::Tx<'query, N>,
    ) -> exec::Task<'query, 'query, 'd, I, api::Direct<(), ()>, Control<SLOT>, exec::Command, 0, N>
    {
        exec::Task::new(self.with_tx(tx), Control::<SLOT>, (), ())
    }
}

/// Installed database application owned by one executor generation.
pub struct Installed<'local, 'd: 'local, I: catalogs::Catalog, const OPEN: bool = false> {
    pub(crate) source: ptr::NonNull<local::State<'d, I>>,
    pub(crate) report: &'local mut open::Completion,
    pub(crate) ownership: marker::PhantomData<(&'local local::State<'d, I>, marker::PhantomPinned)>,
}

impl<'local, 'd: 'local, I: catalogs::Catalog> client::Provider<'d> for Installed<'local, 'd, I> {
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
        // SAFETY: the provider retains this final pinned State; this field is independently shared.
        let borrow = unsafe { &(*source.as_ptr()).borrow };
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
        _: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let source = app.as_ref().get_ref().source.as_ptr();
        // SAFETY: this independently shared Cell does not borrow active execution fields.
        let borrow = unsafe { &(*source).borrow };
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
                let items = unsafe { &(*(*source).local.get()).statements }.inventory();
                match items {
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
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let source = app.as_ref().get_ref().source.as_ptr();
        let borrow = unsafe { &(*source).borrow };
        if borrow.get().is_borrowed() {
            return;
        }
        // SAFETY: no client loans exist and park excludes reentry; Work is disjoint.
        let (work, config, slots) = unsafe {
            (
                &(*source).work,
                &(*source).settings.config,
                &mut (*(*source).local.get()).statements,
            )
        };
        loop {
            match borrow.get() {
                Borrow::Retiring => {
                    if matches!(slots.inventory(), stmt::Inventory::Empty)
                        || turn.next_step(driver.context()).is_none()
                    {
                        break;
                    }
                    let _scope = work.heap.enter();
                    slots.retire_one(work);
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
            if let Err(error) = work.cleanup(slots.controls(), config.work.cleanup) {
                work.health.cleanup(error);
            }
        }
    }
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Transaction<'call, 'd, I> {
    pub fn commit(
        mut self,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> + use<'call, 'd, I> {
        dope_fiber::fiber!('d => async move {
            let tx = exec::Tx::new(&self.failed);
            tx.check()?;
            let result = self.native.control::<1, 1>(tx).await;
            if result.is_ok() || matches!(self.native.tx_state(), sys::Tx::Idle) {
                mem::forget(self);
            }
            result
        })
    }

    pub fn rollback(
        mut self,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> + use<'call, 'd, I> {
        dope_fiber::fiber!('d => async move {
            exec::Tx::new(&self.failed).rollback()?;
            let result = self.native.control::<2, 0>(exec::Tx::NONE).await;
            if result.is_ok() || matches!(self.native.tx_state(), sys::Tx::Idle) {
                mem::forget(self);
            }
            result
        })
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 1> for Transaction<'_, 'd, I> {
    type Catalog = I;

    fn native<'call>(&'call mut self) -> Native<'call, 'd, I, 1>
    where
        'd: 'call,
    {
        self.native.with_tx(exec::Tx::new(&self.failed))
    }
}

impl<I: catalogs::Catalog> Drop for Transaction<'_, '_, I> {
    fn drop(&mut self) {
        if !self.failed.get().is_some_and(sys::Fault::is_aborted) {
            // SAFETY: Work is the separately shared field retained by this grant's root.
            unsafe { &(*self.native.source.as_ptr()).work }.rollback();
        }
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Connection<'_, '_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Option<Connection<'_, '_, '_, catalogs::Empty>>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty, 1>>() == 2 * word);
    assert!(mem::size_of::<Installed<'_, '_, catalogs::Empty>>() == 2 * word);
};
