use crate::{
    api,
    port::{self, Instance},
    reply::Error,
};
use cartel_core::deadline::{self, Start as _};
use dope::core::{
    client::Bound,
    driver::schedule::clock::timer,
    executor::task::{Fiber, context::PollCall, wait},
};
use std::{mem::ManuallyDrop, ptr, task::Poll};

#[repr(u8)]
enum AcquirePhase {
    Empty = 0,
    Waiting = AcquireActive::Waiting as u8,
    Failed = AcquireActive::Failed as u8,
}
#[repr(u8)]
enum AcquireActive {
    Waiting = 1,
    Failed = 2,
}

union AcquireValue<'d> {
    alarm: ManuallyDrop<timer::Alarm<'d>>,
    failed: timer::Exhausted,
}

struct Acquisition<'d> {
    phase: AcquirePhase,
    value: AcquireValue<'d>,
}

impl Drop for Acquisition<'_> {
    fn drop(&mut self) {
        match self.phase {
            AcquirePhase::Waiting => unsafe { ManuallyDrop::drop(&mut self.value.alarm) },
            AcquirePhase::Failed | AcquirePhase::Empty => {}
        }
    }
}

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
    pending: Acquisition<'d>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, D: Copy, const ID: u8>
    Acquire<'app, 'port, 'd, I, D, ID>
{
    pub(in crate::api) fn new(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
    ) -> Self {
        match port.deadline.reserve() {
            Ok(alarm) => Self {
                waiter: wait::Waiter::new(),
                port,
                bound,
                target,
                pending: Acquisition {
                    phase: AcquirePhase::Waiting,
                    value: AcquireValue {
                        alarm: ManuallyDrop::new(alarm),
                    },
                },
            },
            Err(cause) => Self {
                waiter: wait::Waiter::new(),
                port,
                bound,
                target,
                pending: Acquisition {
                    phase: AcquirePhase::Failed,
                    value: AcquireValue { failed: cause },
                },
            },
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, D: Copy, const ID: u8> Fiber<'d>
    for Acquire<'app, 'port, 'd, I, D, ID>
{
    type Output = Result<api::Client<'app, 'port, 'd, I, ID, D, api::Acquired<'d>>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        use std::borrow::Borrow as _;
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let active =
            unsafe { ptr::read(ptr::from_ref(&this.pending.phase).cast::<AcquireActive>()) };
        match active {
            AcquireActive::Failed => {
                let cause = unsafe { this.pending.value.failed };
                this.pending.phase = AcquirePhase::Empty;
                Poll::Ready(Err(crate::Error::Deadline(cause).into()))
            }
            AcquireActive::Waiting => {
                let alarm = unsafe { ManuallyDrop::take(&mut this.pending.value.alarm) };
                this.pending.phase = AcquirePhase::Empty;
                let wake = cx.completion();
                let now = cx.driver().driver_ref().clock().now();
                let Some(alarm) = alarm.pending_in(port.deadline.window.borrow(), now, wake) else {
                    waiter.unregister();
                    return Poll::Ready(Err(crate::Error::RequestTimeout(deadline::Elapsed::new(
                        deadline::RequestPhase::Admission,
                    ))
                    .into()));
                };
                match port.requests.poll_frame(&port.shared, cx, waiter) {
                    Poll::Pending => {
                        this.pending.value.alarm = ManuallyDrop::new(alarm.into());
                        this.pending.phase = AcquirePhase::Waiting;
                        Poll::Pending
                    }
                    Poll::Ready(Err(error)) => {
                        drop(alarm);
                        waiter.unregister();
                        Poll::Ready(Err(error))
                    }
                    Poll::Ready(Ok(frame)) => Poll::Ready(Ok(api::Client {
                        port,
                        bound: *this.bound,
                        target: *this.target,
                        input: api::Acquired { frame, alarm },
                    })),
                }
            }
        }
    }
}
