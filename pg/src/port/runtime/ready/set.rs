use crate::protocol::runtime::{Shared, ready::Policy};
use dope::core::executor::task::{Context, wait};
use std::pin;

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(crate) fn try_register<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &Context<'poll, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.ready_waiters.try_register(waiter, ctx)
    }
}
