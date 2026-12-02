use super::Client;
use crate::{port::Instance, reply::Error};
use dope::core::executor::task::{self as fiber, wait};
use std::task;

#[pin_project::pin_project]
struct Wait<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> {
    port: &'port crate::port::Port<'d, I, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> fiber::Fiber<'d>
    for Wait<'app, 'port, 'd, I, ID>
{
    type Output = Result<(), crate::reply::Error<'d, ID>>;

    fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let shared = &this.port.shared;
        if let Some(error) = shared.signals.failure() {
            waiter.unregister();
            return task::Poll::Ready(Err(error));
        }
        if shared.all_ready() {
            waiter.unregister();
            return task::Poll::Ready(Ok(()));
        }
        match shared.try_register(waiter, context) {
            Ok(()) => task::Poll::Pending,
            Err(error) => {
                waiter.unregister();
                task::Poll::Ready(Err(crate::reply::Error::Wait(error)))
            }
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Client<'app, 'port, 'd, I, ID>
{
    pub fn is_failed(self) -> bool {
        self.port.shared.signals.is_failed()
    }

    pub fn is_ready(self) -> bool {
        self.port.shared.count() != 0
    }

    pub fn live_count(self) -> usize {
        self.port.shared.count()
    }

    pub fn wait_ready(self) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let Self {
            port,
            bound: _bound,
            ..
        } = self;
        Wait::<'app, 'port, 'd, I, ID> {
            port,
            waiter: wait::Waiter::new(),
        }
    }
}
