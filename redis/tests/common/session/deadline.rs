use std::task::Poll;

use cartel_redis::client::settings::Capacities;
use dope_fiber::task::{Fiber, Task, context::PollCall};

pub const PAIR: Capacities = Capacities {
    connections: 2,
    response_bytes: 256,
    response_frame_values: 1,
    ..super::CAPACITIES
};

#[pin_project::pin_project]
pub struct Release<F, H> {
    held: Option<H>,
    #[pin]
    waiter: Task<F>,
}

impl<F, H> Release<F, H> {
    pub fn new(waiter: F, held: H) -> Self {
        Self {
            held: Some(held),
            waiter: Task::new(waiter),
        }
    }
}

impl<'d, F: Fiber<'d>, H> Fiber<'d> for Release<F, H> {
    type Output = F::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let this = this.project();
        let (outcome, _) = admit.poll(this.waiter);
        if outcome.is_pending() {
            drop(this.held.take());
        }
        outcome
    }
}
