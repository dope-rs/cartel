use std::{task::Poll, time::Duration};

use dope::core::executor::task::{Fiber, Task, context::PollCall};
use dope_test::harness::peer::{self, TcpAcceptor};

pub trait Peer {
    fn recover(&self) -> Result<(), peer::Error>;
}

impl Peer for TcpAcceptor<'_> {
    fn recover(&self) -> Result<(), peer::Error> {
        let first = self.accept_in(Some(Duration::from_secs(1)))?;
        first.read_wait(Some(Duration::from_secs(1)))?;
        let mut buf = [0_u8; 128];
        assert_ne!(first.read(&mut buf)?, 0);
        let next = self.accept_in(Some(Duration::from_secs(1)))?;
        next.read_wait(Some(Duration::from_secs(1)))?;
        let _ = first.write_all(b"-ERR stale generation\r\n");
        assert_ne!(next.read(&mut buf)?, 0);
        next.write_all(b"+PONG\r\n")
    }
}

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
