use crate::{api::stmt, catalogs, limits, retry, runtime::heap, sys};
use std::{cell, mem, ops::ControlFlow};

mod health;
pub(in crate::engine) use health::Health;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Permission {
    Control,
    Schema,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Idle,
    Active,
    Granted(Permission),
}

pub(crate) struct Work {
    pub(crate) heap: heap::raw::Retained,
    primary: cell::Cell<u64>,
    scope: cell::Cell<Scope>,
    pub(in crate::engine) ending: sys::Ending,
    pub(in crate::engine) health: Health,
    debt: cell::Cell<Debt>,
}

#[derive(Clone, Copy)]
enum Debt {
    None,
    Rollback,
    Failed,
}

pub(in crate::engine) struct Grant<'meter>(&'meter cell::Cell<Scope>);

impl Work {
    pub(crate) const fn new(heap: heap::raw::Retained) -> Self {
        Self {
            heap,
            primary: cell::Cell::new(0),
            scope: cell::Cell::new(Scope::Idle),
            ending: sys::Ending::new(),
            health: Health::new(),
            debt: cell::Cell::new(Debt::None),
        }
    }

    pub(in crate::engine) fn finish(&self, retry: &mut retry::Slot<'_>) {
        self.end();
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
        let result = self
            .begin(progress)
            .and_then(|()| self.native(slots.control::<2>(self)));
        self.end();
        match &result {
            Ok(()) => self.debt.set(Debt::None),
            Err(_) => {
                self.debt.set(Debt::Failed);
                self.health.fail();
            }
        }
        result
    }

    pub(crate) fn native<T>(&self, result: Result<T, sys::Fault>) -> Result<T, crate::Error> {
        match result {
            Ok(_) if !self.has_budget() => Err(crate::Error::WorkExhausted),
            Ok(value) => Ok(value),
            Err(fault) => Err(fault.charged(self).error()),
        }
    }

    pub(crate) fn output<T>(&self, value: T) -> Result<T, sys::Failure> {
        if self.has_budget() {
            Ok(value)
        } else {
            Err(crate::Error::WorkExhausted.into())
        }
    }

    pub(crate) fn charge(&self) -> &Self {
        let _ = self.tick();
        self
    }

    pub(crate) fn admit(&self, primary: limits::Progress) -> Result<(), crate::Error> {
        self.health.check()?;
        self.begin(primary)
    }

    pub(in crate::engine) fn begin(&self, quota: limits::Progress) -> Result<(), crate::Error> {
        if self.scope.get() != Scope::Idle {
            return Err(crate::Error::ReentrantQuery);
        }
        self.primary.set(quota.get());
        self.scope.set(Scope::Active);
        Ok(())
    }

    pub(in crate::engine) fn tick(&self) -> ControlFlow<()> {
        if self.scope.get() == Scope::Idle {
            return ControlFlow::Continue(());
        }
        let left = self.primary.get().saturating_sub(1);
        if left == 0 && self.ending.is_finished() {
            return ControlFlow::Continue(());
        }
        self.primary.set(left);
        if left == 0 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(in crate::engine) fn end(&self) {
        self.scope.set(Scope::Idle);
    }

    pub(in crate::engine) fn grant(&self, role: Permission) -> Grant<'_> {
        self.scope.set(Scope::Granted(role));
        Grant(&self.scope)
    }

    pub(in crate::engine) fn allows(&self, role: Permission) -> bool {
        self.scope.get() == Scope::Granted(role)
            || role == Permission::Control && self.ending.is_active()
    }

    pub(in crate::engine) fn has_budget(&self) -> bool {
        self.primary.get() != 0
    }
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        self.0.set(Scope::Active);
    }
}

const _: () = assert!(mem::size_of::<Work>() <= 12 * mem::size_of::<usize>());
