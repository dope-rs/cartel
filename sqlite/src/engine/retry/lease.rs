use crate::{retry, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use std::task;

impl<'d> retry::raw::Loan<'_, 'd> {
    pub(crate) fn defer<const CALL: bool>(
        &mut self,
        now: clock::Moment<'d>,
        fault: sys::Fault,
        wake: wake::Waker<'d>,
    ) -> task::Poll<Result<(), crate::Error>> {
        let work = &self.config().work;
        let limits = if CALL {
            &work.call.contention
        } else {
            &work.open.contention
        };
        self.slot_mut().defer(limits, now, fault, wake)
    }

    pub(crate) fn wait(&self) -> retry::Wait {
        self.slot().wait()
    }

    pub(crate) fn poll(
        &mut self,
        now: clock::Moment<'d>,
        wake: wake::Waker<'d>,
    ) -> task::Poll<Result<(), crate::Error>> {
        self.slot_mut().poll(now, wake)
    }
}
