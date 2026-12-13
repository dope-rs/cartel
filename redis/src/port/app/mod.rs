use crate::Port;
use dope::core::driver::{route::KeyTag, schedule::ready::wake::Address};
use dope::manifold::client::{app::failure, attempt, close};

pub(crate) mod reply;

pub trait Root<'d, const ID: u8> {
    type Port;
    type Failure: failure::Mode;
    type Receipt<'r>
    where
        Self: 'r;

    fn port(&self) -> &Self::Port;
    fn retired(&self, reason: close::Reason);
    fn complete<'r>(
        &'r self,
        _: &attempt::Completion<'_, 'd, KeyTag<ID>, Self::Receipt<'r>>,
        _: Result<(), attempt::ConnectFault>,
    ) -> Option<Address<'d>> {
        None
    }

    fn settle<'r>(
        &'r self,
        receipt: &attempt::Completion<'_, 'd, KeyTag<ID>, Self::Receipt<'r>>,
        result: Result<(), attempt::ConnectFault>,
    ) {
        if let Some(waiter) = self.complete(receipt, result) {
            waiter.wake();
        }
    }
}

impl<'d, const ID: u8> Root<'d, ID> for Port<'_, 'd, ID> {
    type Port = Self;
    type Failure = failure::Controlled;
    type Receipt<'r>
        = ()
    where
        Self: 'r;

    fn port(&self) -> &Self {
        self
    }

    fn retired(&self, _: close::Reason) {
        self.activity.wake_all();
    }
}
