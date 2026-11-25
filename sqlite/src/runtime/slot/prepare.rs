use crate::api::{stmt, work};
use crate::retry::lease;
use crate::runtime::slot::{Ready, lease::Lease};
use crate::{catalogs, runtime, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use o3::mem::lease::Open;
use std::task;
use work::guard::{self, open};

pub(crate) struct Owner<'slot, 'd, I: catalogs::Catalog> {
    pub(super) arena: &'slot mut runtime::raw::Span,
    pub(crate) guard: guard::Guard<'slot, open::Open>,
    pub(super) lease: Lease<'slot, 'd, I, Open>,
}

impl<'s, 'd, I: catalogs::Catalog> Owner<'s, 'd, I> {
    pub(crate) fn retry(&mut self) -> (&guard::Guard<'s, open::Open>, lease::Open<'_, 'd>) {
        (&self.guard, self.lease.open())
    }

    pub(crate) fn ready(self, engine: stmt::Engine<'s, I>) -> Ready<'s, 'd, I> {
        drop(self.guard);
        Ready {
            engine,
            arena: self.arena,
            lease: self.lease.ready(),
        }
    }

    pub(crate) fn commit(
        &self,
        statements: &mut stmt::Engine<'s, I>,
        _: crate::open::schema::Transaction,
    ) -> Result<(), sys::Failure> {
        // Charge the fixed control before its irreversible native completion.
        let guard = &self.guard;
        if !guard.charge().available() {
            return Err(crate::Error::WorkExhausted.into());
        }
        match stmt::control::COMMIT.execute(statements.controls(), guard.work()) {
            Ok(()) => Ok(()),
            Err(fault) => Err(sys::Failure::Native(fault.charged(guard.work()))),
        }
    }
}

pub(crate) fn defer<'d>(
    fault: sys::Fault,
    (guard, mut retry): (&guard::Guard<'_, open::Open>, lease::Open<'_, 'd>),
    now: clock::Moment<'d>,
    wake: wake::Waker<'d>,
) -> task::Poll<Result<(), crate::Error>> {
    if guard.work().available() {
        retry.defer(now, fault, wake)
    } else {
        task::Poll::Ready(Err(fault.busy()))
    }
}
