use crate::{
    api::{Source, exec, stmt},
    catalogs, open, retry, row,
    runtime::{local, slot},
    sys,
};
use dope_core::executor::task::Fiber;
use dope_core::{client, executor};
use std::{cell, convert::Infallible, marker, mem};
use stmt::control::Control;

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
    app: client::Bound<'app, 'd, Installed<'local, 'd, I>, &'local local::State<'d, I>>,
}

impl<'app, 'local: 'app, 'd: 'local, I: catalogs::Catalog> Connection<'app, 'local, 'd, I> {
    pub fn split(&mut self) -> (Native<'_, 'd, I>, row::Arena<'_>) {
        let source = *self.app;
        // SAFETY: this connection grant exclusively owns the rows field. Native below
        // grants only Local/retry; neither capability can reissue the other's loan.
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

/// Statement and retry authority, independent of retained row backing.
pub struct Native<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty, const N: usize = 0> {
    pub(crate) source: &'call local::State<'d, I>,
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
        self.with_tx(self.transaction)
    }
}

impl<'call, 'd: 'call, I: catalogs::Catalog, const CURRENT: usize> Native<'call, 'd, I, CURRENT> {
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
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Native<'call, 'd, I> {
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
    ) -> exec::Task<'query, 'd, I, (), Control<SLOT>, exec::Command, N> {
        exec::Task::new(self.with_tx(tx), Control::<SLOT>, (), ())
    }
}

/// Installed database application owned by one executor generation.
pub struct Installed<'local, 'd: 'local, I: catalogs::Catalog, const OPEN: bool = false> {
    pub(crate) source: &'local local::State<'d, I>,
    pub(crate) report: &'local mut open::Completion,
    pub(crate) pinned: marker::PhantomPinned,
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

impl<I: catalogs::Catalog, const OPEN: bool> Drop for Installed<'_, '_, I, OPEN> {
    fn drop(&mut self) {
        let work = &self.source.work;
        // SAFETY: all client loans have ended and this owner alone retires the connection.
        let (local, retry) =
            unsafe { (&mut *self.source.local.get(), &mut *self.source.retry.get()) };
        let _scope = work.heap.enter();
        local.statements.retire_all::<false>(work);
        if OPEN {
            work.meter.finish();
        }
        retry.finish();
        drop(local.connection.take());
        work.health.complete(&mut self.report.errors);
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog> executor::raw::Layout<'d>
    for Installed<'local, 'd, I>
{
    type Scope = Infallible;
    type ParkPlan = ();
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Transaction<'call, 'd, I> {
    pub fn commit(
        mut self,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> + use<'call, 'd, I> {
        dope_fiber::fiber!('d => async move {
            let tx = exec::Tx::new(&self.failed);
            tx.check()?;
            let result = self.native.control::<1, 1>(tx).await;
            if result.is_ok() || matches!(exec::raw::transaction(&mut self.native), sys::Tx::Idle) {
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
            if result.is_ok() || matches!(exec::raw::transaction(&mut self.native), sys::Tx::Idle) {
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
            self.native.source.work.rollback();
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
