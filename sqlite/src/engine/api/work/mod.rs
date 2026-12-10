use crate::{limits, sys};
use std::{cell, mem, num::NonZeroU32, ops::ControlFlow};

mod health;
mod sealed;
pub(in crate::engine) use health::Health;
pub(in crate::engine) use sealed::Claim;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Permission {
    Control,
    Schema,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine::api) enum Scope {
    Idle,
    Active,
    Granted(Permission),
}

pub(crate) struct Work {
    pub(in crate::engine::api) primary: cell::Cell<u64>,
    scope: cell::Cell<Scope>,
    pub(in crate::engine) ending: sys::Ending,
    pub(in crate::engine) health: Health,
    pub(in crate::engine) debt: cell::Cell<Debt>,
}

#[derive(Clone, Copy)]
pub(in crate::engine) enum Debt {
    None,
    /// An abandoned savepoint depth, or else the whole transaction.
    Owed(Option<NonZeroU32>),
    Failed,
}

pub(in crate::engine) struct Grant<'meter>(&'meter cell::Cell<Scope>);

impl Work {
    pub(crate) const fn new() -> Self {
        Self {
            primary: cell::Cell::new(0),
            scope: cell::Cell::new(Scope::Idle),
            ending: sys::Ending::new(),
            health: Health::new(),
            debt: cell::Cell::new(Debt::None),
        }
    }

    pub(crate) fn rollback(&self) {
        if !matches!(self.debt.get(), Debt::Failed) {
            self.debt.set(Debt::Owed(None));
        }
    }

    pub(in crate::engine) fn has_rollback(&self) -> bool {
        matches!(self.debt.get(), Debt::Owed(_))
    }

    /// Dropping an outer scope also undoes its abandoned children.
    pub(in crate::engine) fn abandon(&self, depth: NonZeroU32) {
        if matches!(self.debt.get(), Debt::None | Debt::Owed(Some(_))) {
            self.debt.set(Debt::Owed(Some(depth)));
        }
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

    pub(crate) fn charge<const UNITS: u64>(&self) -> &Self {
        self.primary.set(self.primary.get().saturating_sub(UNITS));
        self
    }

    fn start(&self, quota: limits::Progress) {
        self.primary.set(quota.get());
        self.scope.set(Scope::Active);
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

    fn end(&self) {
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
