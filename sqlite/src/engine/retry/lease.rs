use crate::{config, engine::retry, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use std::task;

pub(crate) struct Lease<'slot, 'd, const CALL: bool>(retry::raw::Loan<'slot, 'd>);

pub(crate) type Open<'slot, 'd> = Lease<'slot, 'd, false>;
pub(crate) type Call<'slot, 'd> = Lease<'slot, 'd, true>;

impl<'slot, 'd> retry::raw::Loan<'slot, 'd> {
    pub(crate) fn open(&mut self) -> Open<'_, 'd> {
        Lease(self.reborrow())
    }

    pub(crate) fn call(self) -> Call<'slot, 'd> {
        Lease(self)
    }
}

impl<'slot, 'd, const CALL: bool> Lease<'slot, 'd, CALL> {
    pub(crate) fn config(&self) -> &'slot config::Config {
        self.0.config()
    }

    pub(crate) fn defer(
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
        self.0.slot_mut().defer(limits, now, fault, wake)
    }

    pub(crate) fn wait(&self) -> retry::Wait {
        self.0.slot().wait()
    }

    pub(crate) fn poll(
        &mut self,
        now: clock::Moment<'d>,
        wake: wake::Waker<'d>,
    ) -> task::Poll<Result<(), crate::Error>> {
        self.0.slot_mut().poll(now, wake)
    }
}

impl<const CALL: bool> Drop for Lease<'_, '_, CALL> {
    fn drop(&mut self) {
        if CALL {
            self.0.finish();
        }
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Open<'static, 'static>>() == word);
    assert!(size_of::<Call<'static, 'static>>() == word);
};
