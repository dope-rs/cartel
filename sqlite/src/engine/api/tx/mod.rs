use crate::{api, catalogs, conn, sys};
use api::{Source, exec, stmt::control::Control};
use dope_core::executor::task::Fiber;
use std::{cell, mem};

/// A transaction capability whose native calls cannot outlive it.
pub struct Transaction<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    native: conn::Native<'call, 'd, I>,
    failed: cell::Cell<Option<sys::Fault>>,
}

impl<'call, 'd: 'call, I: catalogs::Catalog> conn::Native<'call, 'd, I> {
    pub fn transaction(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Transaction<'_, 'd, I>, crate::Error>> + use<'_, 'call, 'd, I>
    {
        let mut native = self.reborrow();
        dope_fiber::fiber!('d => async move {
            native.control::<0, 0>(exec::Tx::NONE).await?;
            Ok(Transaction { native, failed: cell::Cell::new(None) })
        })
    }

    fn control<'query, const SLOT: usize, const N: usize>(
        &'query mut self,
        transaction: exec::Tx<'query, N>,
    ) -> exec::Task<'query, 'query, 'd, I, api::Direct<(), ()>, Control<SLOT>, exec::Command, 0, N>
    {
        exec::Task::new(self.with_transaction(transaction), Control::<SLOT>, (), ())
    }
}

impl<'call, 'd: 'call, I: catalogs::Catalog> Transaction<'call, 'd, I> {
    pub fn commit(
        mut self,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> + use<'call, 'd, I> {
        dope_fiber::fiber!('d => async move {
            let transaction = exec::Tx::new(&self.failed);
            transaction.check()?;
            let result = self.native.control::<1, 1>(transaction).await;
            if result.is_ok() || matches!(self.native.transaction_state(), sys::Tx::Idle) {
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
            if result.is_ok() || matches!(self.native.transaction_state(), sys::Tx::Idle) {
                mem::forget(self);
            }
            result
        })
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 1> for Transaction<'_, 'd, I> {
    type Catalog = I;

    fn native<'call>(&'call mut self) -> conn::Native<'call, 'd, I, 1>
    where
        'd: 'call,
    {
        self.native.with_transaction(exec::Tx::new(&self.failed))
    }
}

impl<I: catalogs::Catalog> Drop for Transaction<'_, '_, I> {
    fn drop(&mut self) {
        if !self.failed.get().is_some_and(sys::Fault::is_aborted) {
            self.native.work().rollback();
        }
    }
}
