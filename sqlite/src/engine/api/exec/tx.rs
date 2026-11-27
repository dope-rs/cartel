use crate::{
    api::stmt::{
        self,
        access::{Access, Authority},
    },
    sys,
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
}

impl<const N: usize> Tx<'_, N> {
    pub(crate) fn check(self) -> result::Result<(), crate::Error> {
        let Some(failed) = self.0.first().copied() else {
            return Ok(());
        };
        match failed.get() {
            Some(fault) => Err(fault.error()),
            None => Ok(()),
        }
    }

    pub(crate) fn rollback(self) -> result::Result<(), crate::Error> {
        if let Some(fault) = self.0.first().copied().and_then(cell::Cell::get)
            && fault.is_aborted()
        {
            return Err(fault.error());
        }
        Ok(())
    }

    /// Retains native failures and the rollback owed by an invalid control scope.
    pub(crate) fn failure<A: Access>(
        self,
        stmt: &stmt::Prepared<'_>,
        work: &crate::api::work::Work,
        _: &A,
        action: sys::Action,
        code: sys::Code,
    ) -> sys::Fault {
        let fault = sys::Fault::new(action, code);
        let busy = fault.is_busy();
        let control = !matches!(A::AUTHORIZATION, Authority::Plain);
        let commit = matches!(A::AUTHORIZATION, Authority::Commit);
        if self.0.is_empty() && ((!busy && !control) || (busy && commit)) {
            return fault;
        }
        let step = action == sys::Action::Step;
        match (stmt.transaction(), busy) {
            (sys::Tx::Active, true) if commit => {
                if step && let Some(first) = self.0.first().copied().and_then(cell::Cell::get) {
                    return first;
                }
                return fault;
            }
            (sys::Tx::Active, true) => {
                let failure = fault.transaction();
                if let Some(state) = self.0.first().copied() {
                    state.set(Some(failure));
                }
                return failure;
            }
            (sys::Tx::Active, false) if control => work.pending.transaction(),
            (sys::Tx::Active, _) => return fault,
            (sys::Tx::Idle, _) => {}
        }
        if let Some(state) = self.0.first().copied() {
            let aborted = fault.abort();
            state.set(Some(aborted));
            if busy && step {
                return aborted;
            }
        }
        fault
    }
}

const _: () = assert!(
    mem::size_of::<Tx<'static, 0>>() == 0
        && mem::size_of::<Tx<'static, 1>>()
            == mem::size_of::<&'static cell::Cell<Option<sys::Fault>>>()
);
