use crate::{
    api::{stmt::control::Program, work::Work},
    catalogs, sys,
};
use std::{cell, mem, result};

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(crate) struct Tx<'transaction, const N: usize>(
    [&'transaction cell::Cell<Option<sys::Fault>>; N],
);

impl Tx<'_, 0> {
    pub(crate) const NONE: Self = Self([]);
}

impl<'transaction> Tx<'transaction, 1> {
    pub(crate) const fn new(failed: &'transaction cell::Cell<Option<sys::Fault>>) -> Self {
        Self([failed])
    }

    pub(crate) fn is_aborted(self) -> bool {
        self.0[0].get().is_some_and(sys::Fault::is_aborted)
    }
}

impl<const N: usize> Tx<'_, N> {
    pub(crate) fn abort(self, fault: sys::Fault) {
        if let Some(state) = self.0.first() {
            state.set(Some(fault.abort()));
        }
    }

    pub(crate) fn check(self) -> result::Result<(), crate::Error> {
        let Some(failed) = self.0.first().copied() else {
            return Ok(());
        };
        match failed.get() {
            Some(fault) => Err(fault.error()),
            None => Ok(()),
        }
    }

    /// Retains native failures and the rollback owed by an invalid control scope.
    #[cold]
    pub(crate) fn failure<I: catalogs::Catalog, C: Program<I>, const STEP: bool>(
        self,
        stmt: &mut sys::Statement<'_>,
        work: &Work,
        fault: sys::Fault,
    ) -> sys::Fault {
        if STEP {
            stmt.reset();
        }
        let busy = fault.is_busy();
        let state = self.0.first().copied();
        if state.is_none() && ((!busy && !C::CONTROL) || (busy && C::COMMIT)) {
            return fault;
        }
        let (failure, report) = match stmt.is_active() {
            true if busy && C::COMMIT => {
                if STEP && let Some(first) = state.and_then(cell::Cell::get) {
                    return first;
                }
                return fault;
            }
            true if busy => (fault.transaction(), true),
            true if !C::CONTROL => return fault,
            active => {
                if active {
                    work.rollback();
                }
                (fault.abort(), STEP && busy && state.is_some())
            }
        };
        if let Some(state) = state
            && state.get().is_none()
        {
            state.set(Some(failure));
        }
        if report { failure } else { fault }
    }
}

const _: () = assert!(
    mem::size_of::<Tx<'_, 0>>() == 0
        && mem::size_of::<Tx<'_, 1>>() == mem::size_of::<&cell::Cell<Option<sys::Fault>>>()
);
