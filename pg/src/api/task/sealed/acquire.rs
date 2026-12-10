use crate::{
    Error::{Deadline, RequestTimeout},
    api,
    port::{self, Instance},
    reply::Error,
};
use cartel_core::deadline::Start as _;
use dope::core::{
    client::Bound,
    driver::schedule::clock::timer,
    executor::task::{Fiber, context::PollCall, wait},
};
use std::mem;
use std::task::{Poll, ready};

#[pin_project::pin_project]
pub(in crate::api) struct Acquire<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd>,
    D: Copy,
    const ID: u8,
> {
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
    bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    port: &'port port::Port<'d, I, ID>,
    target: D,
    clock: Poll<Result<timer::Alarm<'d>, timer::Exhausted>>,
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, D: Copy, const ID: u8>
    Acquire<'app, 'port, 'd, I, D, ID>
{
    pub(in crate::api) fn new(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
    ) -> Self {
        Self {
            waiter: wait::Waiter::new(),
            port,
            bound,
            target,
            clock: Poll::Ready(port.deadline.reserve()),
        }
    }
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, D: Copy, const ID: u8> Fiber<'d>
    for Acquire<'app, 'port, 'd, I, D, ID>
{
    type Output =
        Result<api::Client<'app, 'port, 'd, I, ID, D, api::Acquired<'d, I>>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let reserved = mem::replace(this.clock, Poll::Pending).map_err(Deadline)?;
        let alarm = ready!(port.deadline.poll_admit(reserved, cx)).map_err(RequestTimeout)?;
        let waiter = this.waiter.as_ref();
        match port.requests.poll_frame(&port.shared, cx, waiter)? {
            Poll::Pending => {
                *this.clock = Poll::Ready(Ok(alarm.into()));
                Poll::Pending
            }
            Poll::Ready(frame) => Poll::Ready(Ok(api::Client {
                port,
                bound: *this.bound,
                target: *this.target,
                input: api::Acquired { frame, alarm },
            })),
        }
    }
}
