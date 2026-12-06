pub(crate) mod ffi;
mod opening;

use crate::{
    api::{Source, exec, stmt},
    catalogs,
    runtime::local,
    sys,
};
use dope_core::executor::task::Fiber;
use dope_fiber::{dope, fiber};
use std::{cell, marker, mem};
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

/// Statement and retry authority, independent of retained row backing.
pub struct Native<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty, const N: usize = 0> {
    pub(crate) source: &'call local::State<'d, I>,
    pub(crate) transaction: exec::Tx<'call, N>,
    ownership: marker::PhantomData<&'call mut local::Execution<'d, I>>,
}

/// A transaction capability whose native calls cannot outlive it.
pub struct Transaction<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    native: Native<'call, 'd, I>,
    failed: cell::Cell<Option<sys::Fault>>,
}

impl<'d, I: catalogs::Catalog, const N: usize> Source<'d, N> for Native<'_, 'd, I, N> {
    type Catalog = I;

    fn native(&mut self) -> Native<'_, 'd, I, N> {
        self.with_tx(self.transaction)
    }
}

impl<'d, I: catalogs::Catalog, const CURRENT: usize> Native<'_, 'd, I, CURRENT> {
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

impl<'d, I: catalogs::Catalog> Native<'_, 'd, I> {
    pub fn transaction(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Transaction<'_, 'd, I>, crate::Error>> {
        let mut native = self.native();
        fiber!('d => async move {
            native.control::<0, 0>(exec::Tx::NONE).await?;
            Ok(Transaction { native, failed: cell::Cell::new(None) })
        })
    }

    fn control<'query, const SLOT: usize, const N: usize>(
        &'query mut self,
        tx: exec::Tx<'query, N>,
    ) -> exec::raw::Task<'query, 'd, I, (), Control<SLOT>, exec::Command, N> {
        exec::raw::Task::new(self.with_tx(tx), Control::<SLOT>, (), ())
    }
}

impl<'d, I: catalogs::Catalog> Transaction<'_, 'd, I> {
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl Fiber<'d, Output = Result<T, crate::sql::FinishError<E, crate::Error>>> {
        fiber!('d => async move {
            let end = match &outcome {
                Ok(_) => self.commit().await,
                Err(_) => self.rollback().await,
            };
            crate::sql::FinishError::settle(outcome, end)
        })
    }

    pub fn commit(mut self) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        fiber!('d => async move {
            let tx = exec::Tx::new(&self.failed);
            tx.check()?;
            let result = self.native.control::<1, 1>(tx).await;
            if result.is_ok() || matches!(ffi::transaction(&mut self.native), sys::Tx::Idle) {
                mem::forget(self);
            }
            result
        })
    }

    pub fn rollback(mut self) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        fiber!('d => async move {
            if let Some(fault) = self.failed.get()
                && fault.is_aborted()
            {
                return Err(fault.error());
            }
            let result = self.native.control::<2, 0>(exec::Tx::NONE).await;
            if result.is_ok() || matches!(ffi::transaction(&mut self.native), sys::Tx::Idle) {
                mem::forget(self);
            }
            result
        })
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 1> for Transaction<'_, 'd, I> {
    type Catalog = I;

    fn native(&mut self) -> Native<'_, 'd, I, 1> {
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
    assert!(mem::size_of::<ffi::Connection<'_, '_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Option<ffi::Connection<'_, '_, '_, catalogs::Empty>>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty, 1>>() == 2 * word);
    assert!(mem::size_of::<ffi::Installed<'_, '_, catalogs::Empty>>() == 2 * word);
};
