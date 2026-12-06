use crate::{api::stmt, catalogs, limits, retry, runtime::heap, sys};
use meter::Meter;
use std::{cell, mem};

mod health;
mod meter;
pub(in crate::engine) use health::Health;

pub(crate) struct Work {
    pub(crate) heap: heap::raw::Retained,
    pub(in crate::engine) meter: Meter,
    pub(in crate::engine) health: Health,
    debt: cell::Cell<Debt>,
}

#[derive(Clone, Copy)]
enum Debt {
    None,
    Rollback,
    Failed,
}

impl Work {
    pub(crate) const fn new(heap: heap::raw::Retained) -> Self {
        Self {
            heap,
            meter: Meter::new(),
            health: Health::new(),
            debt: cell::Cell::new(Debt::None),
        }
    }

    pub(in crate::engine) fn finish(&self, retry: &mut retry::Slot<'_>) {
        self.meter.finish();
        retry.finish();
    }

    pub(crate) fn rollback(&self) {
        if !matches!(self.debt.get(), Debt::Failed) {
            self.debt.set(Debt::Rollback);
        }
    }

    pub(in crate::engine) fn has_rollback(&self) -> bool {
        matches!(self.debt.get(), Debt::Rollback)
    }

    pub(crate) fn cleanup<I: catalogs::Catalog>(
        &self,
        slots: &mut stmt::raw::Storage<I>,
        progress: limits::Progress,
    ) -> Result<(), crate::Error> {
        if !self.has_rollback() {
            return Ok(());
        }
        let result = match self.meter.cleanup(progress) {
            Ok(()) => self.native(slots.rollback(self)),
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => {
                self.debt.set(Debt::None);
                self.meter.finish();
                Ok(())
            }
            Err(error) => {
                self.debt.set(Debt::Failed);
                self.health.fail();
                self.meter.reset();
                Err(error)
            }
        }
    }

    pub(crate) fn native<T>(&self, result: Result<T, sys::Fault>) -> Result<T, crate::Error> {
        match result {
            Ok(_) if !self.meter.has_budget() => Err(crate::Error::WorkExhausted),
            Ok(value) => Ok(value),
            Err(fault) => Err(fault.charged(self).error()),
        }
    }

    pub(crate) fn output<T>(&self, value: T) -> Result<T, sys::Failure> {
        if self.meter.has_budget() {
            Ok(value)
        } else {
            Err(crate::Error::WorkExhausted.into())
        }
    }

    pub(crate) fn charge(&self) -> &Self {
        let _ = self.meter.tick();
        self
    }

    pub(crate) fn admit(&self, primary: limits::Progress) -> Result<(), crate::Error> {
        self.health.check()?;
        self.meter.begin_call(primary)
    }
}

const _: () = assert!(mem::size_of::<Work>() <= 12 * mem::size_of::<usize>());
