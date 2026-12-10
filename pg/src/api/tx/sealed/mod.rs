mod ending;
use crate::api::tx::End;
use crate::{
    api::task::lease::{Lease, Target as _},
    port::{self, Instance, ready::targets::Transaction, sessions::peers::Lifecycle},
    reply::Error,
};
use cartel_core::deadline::{self, Start as _};
use dope::core::{
    driver::schedule::clock::timer,
    executor::task::{Fiber, context::PollCall, wait},
};
use ending::Ending;
use std::{
    mem::{self, ManuallyDrop},
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8> {
    port: &'port port::Port<'d, I, ID>,
    state: Ending<'port, 'd, ID>,
    alarm: Option<timer::Alarm<'d>>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

pub(super) fn finish<'app, 'port, 'd, I: Instance<Queries: 'd>, const ID: u8>(
    lease: Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>,
    end: &'port End<'d>,
) -> Finish<'app, 'port, 'd, I, ID> {
    let port = lease.client.port;
    let reserved = port.deadline.reserve();
    let target = lease.settle();
    let (state, alarm) = match reserved {
        Ok(alarm) => (Ending::Initial(target, end), Some(alarm)),
        Err(error) => (Ending::Rejected(target, error), None),
    };
    Finish {
        port,
        state,
        alarm,
        waiter: wait::Waiter::new(),
    }
}

#[pin_project::pinned_drop]
impl<'d, I: Instance<Queries: 'd>, const ID: u8> PinnedDrop for Finish<'_, '_, 'd, I, ID> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        drop(this.state.abort(this.port, crate::Error::Closed));
    }
}

impl<'d, I, const ID: u8> Fiber<'d> for Finish<'_, '_, 'd, I, ID>
where
    I: Instance<Queries: 'd>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let Some(alarm) = this.alarm.as_ref() else {
            if let Ending::Rejected(target, error) = this.state {
                let cause = crate::Error::Deadline(*error);
                target.abort::<true>(port, cause);
                *this.state = Ending::Done;
                return Poll::Ready(Err(cause.into()));
            }
            return Poll::Pending;
        };

        if port.deadline.poll(alarm, cx).is_ready() {
            let point = match this.state {
                Ending::Encoded(_) => deadline::RequestPhase::Admission,
                Ending::Receiving(_) => deadline::RequestPhase::Response,
                _ => deadline::RequestPhase::Settlement,
            };
            let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
            drop(this.alarm.take());
            let first = this.state.abort(port, cause);
            waiter.unregister();
            return Poll::Ready(Err(first.unwrap_or_else(|| cause.into())));
        }

        let failure = loop {
            match this.state {
                Ending::Initial(target, end) => {
                    if let Err(error) = ready!(port.poll_idle(*target, waiter, cx)) {
                        waiter.unregister();
                        drop(this.alarm.take());
                        drop(this.state.abort(port, crate::Error::Closed));
                        return Poll::Ready(Err(error));
                    }
                    *this.state = Ending::encoded(*target, end);
                }
                Ending::Encoded(encoded) => {
                    // SAFETY: this phase owns the frame through every pending registration.
                    if let Err(error) =
                        ready!(unsafe { port::raw::register(port, encoded, cx, waiter) })
                    {
                        drop(this.state.abort(port, crate::Error::Closed));
                        break error;
                    }
                    // SAFETY: register has consumed the frame and installed the receiver in its place.
                    *this.state =
                        Ending::Receiving(unsafe { ManuallyDrop::take(&mut encoded.receiving) });
                }
                Ending::Receiving(active) => {
                    let wake = cx.completion();
                    let outcome = ready!(active.terminal.poll_unit(cx.region_token(), Some(wake)));
                    let target = active.target;
                    // SAFETY: each outcome takes this sole terminal out of Receiving before retiring it.
                    let terminal = unsafe { ptr::read(&active.terminal) };
                    if let Err(error) = outcome {
                        *this.state = Ending::Settling(target, error.into());
                        terminal.retire();
                        continue;
                    }
                    *this.state = Ending::Done;
                    terminal.retire();
                    if matches!(
                        port.shared.connection(target.0.conn),
                        Some((_, Lifecycle::Ready { .. }))
                    ) {
                        drop(this.alarm.take());
                        return Poll::Ready(Ok(()));
                    }
                    break crate::Error::Closed.into();
                }
                Ending::Settling(target, _) => {
                    if ready!(port.shared.poll_settled(*target, waiter, cx)).is_err() {
                        target.abort::<true>(port, crate::Error::Closed);
                    }
                    let Ending::Settling(_, error) = mem::replace(this.state, Ending::Done) else {
                        return Poll::Pending;
                    };
                    waiter.unregister();
                    break error;
                }
                Ending::Rejected(..) | Ending::Done => return Poll::Pending,
            }
        };

        drop(this.alarm.take());
        Poll::Ready(Err(failure))
    }
}
