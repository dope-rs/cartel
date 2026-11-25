use crate::api::work;
use std::{marker, mem};

pub(crate) mod call;
pub(crate) mod open;

#[repr(transparent)]
pub(crate) struct Guard<'work, R> {
    work: &'work work::Work,
    role: marker::PhantomData<R>,
}

impl<'work, R> Guard<'work, R> {
    pub(super) const fn new(work: &'work work::Work) -> Self {
        Self {
            work,
            role: marker::PhantomData,
        }
    }

    pub(crate) const fn work(&self) -> &'work work::Work {
        self.work
    }
}

impl<'work> Guard<'work, open::Open> {
    pub(crate) fn charge(&self) -> &'work work::Work {
        // Every preparation starts a fresh native progress interval. Charge its
        // final partial quantum against the same aggregate opening budget.
        self.work.meter.tick();
        self.work
    }
}

impl<R> Drop for Guard<'_, R> {
    fn drop(&mut self) {
        self.work.meter.finish();
    }
}

const _: () = {
    let word = mem::size_of::<&work::Work>();
    assert!(mem::size_of::<Guard<'static, call::Call>>() == word);
    assert!(mem::size_of::<Guard<'static, open::Open>>() == word);
};
