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
use std::{cell, mem, num::NonZeroU32};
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
pub struct Native<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    pub(crate) source: &'call local::State<'d, I>,
}

/// A transaction capability whose native calls cannot outlive it.
pub struct Transaction<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    native: Native<'call, 'd, I>,
    failed: cell::Cell<Option<sys::Fault>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionBehavior {
    Deferred,
    Immediate,
    Exclusive,
}

pub struct Savepoint<'call, 'd: 'call, I: catalogs::Catalog = catalogs::Empty> {
    sql: exec::Sql<'call, 'd, I, 1>,
    depth: NonZeroU32,
}

impl TransactionBehavior {
    pub fn begin<'s, 'd: 's, S: Source<'d, 0>>(
        self,
        source: &'s mut S,
    ) -> impl Fiber<'d, Output = Result<Transaction<'s, 'd, S::Catalog>, crate::Error>> {
        let native = Native {
            source: source.sql().source,
        };
        fiber!('d => async move {
            let sql = match self {
                Self::Deferred => return native.deferred().await,
                Self::Immediate => sys::Sql::IMMEDIATE,
                Self::Exclusive => sys::Sql::EXCLUSIVE,
            };
            native.sql().begin(sql).await?;
            Ok(native.started())
        })
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 0> for Native<'_, 'd, I> {
    type Catalog = I;

    fn sql(&self) -> exec::Sql<'_, 'd, I, 0> {
        exec::Sql {
            source: self.source,
            tx: exec::Tx::NONE,
        }
    }
}

impl<'s, 'd, I: catalogs::Catalog> Native<'s, 'd, I> {
    pub fn transaction(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Transaction<'_, 'd, I>, crate::Error>> {
        Native {
            source: self.source,
        }
        .deferred()
    }

    fn deferred(mut self) -> impl Fiber<'d, Output = Result<Transaction<'s, 'd, I>, crate::Error>> {
        fiber!('d => async move {
            self.control::<0, 0>(exec::Tx::NONE).await?;
            Ok(self.started())
        })
    }

    fn started(self) -> Transaction<'s, 'd, I> {
        Transaction {
            native: self,
            failed: cell::Cell::new(None),
        }
    }

    fn control<'query, const SLOT: usize, const N: usize>(
        &'query mut self,
        tx: exec::Tx<'query, N>,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        exec::raw::Task::<I, _, _, exec::Command, N>::new(
            exec::Sql {
                source: self.source,
                tx,
            },
            Control::<SLOT>,
            (),
            (),
        )
    }
}

impl<'d, I: catalogs::Catalog> Transaction<'_, 'd, I> {
    pub fn savepoint(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Savepoint<'_, 'd, I>, crate::Error>> {
        Savepoint::open(self.sql(), NonZeroU32::MIN)
    }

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
            self.ended(result)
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
            self.ended(result)
        })
    }

    fn ended(self, result: Result<(), crate::Error>) -> Result<(), crate::Error> {
        if result.is_ok() || ffi::db(self.native.source).is_ok_and(|db| !db.is_active()) {
            mem::forget(self);
        }
        result
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 1> for Transaction<'_, 'd, I> {
    type Catalog = I;

    fn sql(&self) -> exec::Sql<'_, 'd, I, 1> {
        exec::Sql {
            source: self.native.source,
            tx: exec::Tx::new(&self.failed),
        }
    }
}

impl<I: catalogs::Catalog> Drop for Transaction<'_, '_, I> {
    fn drop(&mut self) {
        if !exec::Tx::new(&self.failed).is_aborted() {
            self.native.source.work.rollback();
        }
    }
}

impl<'s, 'd, I: catalogs::Catalog> Savepoint<'s, 'd, I> {
    fn open(
        sql: exec::Sql<'s, 'd, I, 1>,
        depth: NonZeroU32,
    ) -> impl Fiber<'d, Output = Result<Self, crate::Error>> {
        fiber!('d => async move {
            sql.command(sys::Control::Save(depth))?;
            Ok(Self { sql, depth })
        })
    }

    pub fn savepoint(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Savepoint<'_, 'd, I>, crate::Error>> {
        Savepoint::open(self.sql(), self.depth.saturating_add(1))
    }

    /// Undoes this scope's writes and retains the savepoint for reuse.
    pub fn rollback_to(&mut self) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        fiber!('d => async move { self.sql.command(sys::Control::Rewind(self.depth)) })
    }

    pub fn release(self) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        fiber!('d => async move {
            self.sql.command(sys::Control::Release(self.depth))?;
            mem::forget(self);
            Ok(())
        })
    }
}

impl<'d, I: catalogs::Catalog> Source<'d, 1> for Savepoint<'_, 'd, I> {
    type Catalog = I;

    fn sql(&self) -> exec::Sql<'_, 'd, I, 1> {
        exec::Sql {
            source: self.sql.source,
            tx: self.sql.tx,
        }
    }
}

impl<I: catalogs::Catalog> Drop for Savepoint<'_, '_, I> {
    fn drop(&mut self) {
        if !self.sql.tx.is_aborted() {
            self.sql.source.work.abandon(self.depth);
        }
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<ffi::Connection<'_, '_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<Option<ffi::Connection<'_, '_, '_, catalogs::Empty>>>() == word);
    assert!(mem::size_of::<Native<'_, '_, catalogs::Empty>>() == word);
    assert!(mem::size_of::<ffi::Installed<'_, '_, catalogs::Empty>>() == 2 * word);
};
