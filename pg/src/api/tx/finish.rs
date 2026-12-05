use crate::{
    api::{
        request,
        task::{
            self,
            lease::{Lease, Target as _},
        },
        tx::End,
    },
    port::{self, Instance, ready::targets::Transaction, requests, sessions::peers::Settlement},
    reply::Error,
};
use cartel_core::deadline::{self, Start as _};
use dope::core::{
    driver::schedule::clock::timer,
    executor::task::{Fiber, context::PollCall, wait},
};
use std::{
    pin::Pin,
    task::{Poll, ready},
};

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8> {
    port: &'port port::Port<'d, I, ID>,
    state: task::raw::Ending<'port, 'd, ID>,
    alarm: Option<timer::Alarm<'d>>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

pub(super) fn finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>(
    lease: Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>,
    end: End,
) -> Finish<'app, 'port, 'd, I, ID> {
    use task::raw::Ending;
    let port = lease.port;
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
impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8> PinnedDrop
    for Finish<'app, 'port, 'd, I, ID>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        drop(this.state.abort(this.port, crate::Error::Closed));
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, const ID: u8> Fiber<'d> for Finish<'app, 'port, 'd, I, ID>
where
    I: Instance<Queries: 'd>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        use task::raw::Ending;
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let Some(alarm) = this.alarm.as_ref() else {
            if let Ending::Rejected(target, error) = this.state {
                let cause = crate::Error::Deadline(*error);
                target.abort(port, cause);
                *this.state = Ending::Done;
                waiter.unregister();
                return Poll::Ready(Err(cause.into()));
            }
            return Poll::Pending;
        };

        let failure = loop {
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
                return Poll::Ready(Err(match first {
                    Some(error) => error,
                    None => cause.into(),
                }));
            }

            match this.state {
                Ending::Initial(target, end) => {
                    if let Err(error) = ready!(port.poll_idle(*target, waiter, cx)) {
                        break error;
                    }
                    let (sql, boundary) = match end {
                        End::Commit => ("COMMIT", requests::Boundary::Commit),
                        End::Rollback => ("ROLLBACK", requests::Boundary::Close),
                    };
                    let frame = match request::Request::raw(sql).encode(&port.requests.frames, ()) {
                        Ok(frame) => frame,
                        Err(error) => break error.into(),
                    };
                    *this.state = Ending::encoded(*target, frame, boundary);
                }
                Ending::Encoded(_) | Ending::Receiving(_) => {
                    if let Err(error) = ready!(this.state.poll(port, waiter, cx)) {
                        drop(this.state.abort(port, crate::Error::Closed));
                        drop(this.alarm.take());
                        return Poll::Ready(Err(error));
                    }
                }
                Ending::Settling(target, first) => {
                    let outcome = ready!(port.shared.poll_settled(target.0, waiter, cx));
                    let target = *target;
                    let first = first.take();
                    *this.state = Ending::Done;
                    waiter.unregister();
                    drop(this.alarm.take());
                    let result = match outcome {
                        Ok(Settlement::Reusable) => Ok(()),
                        Ok(Settlement::Lost) => Err(crate::Error::Closed.into()),
                        Err(error) => {
                            target.abort(port, crate::Error::Closed);
                            Err(Error::Wait(error))
                        }
                    };
                    return Poll::Ready(match first {
                        Some(error) => Err(error),
                        None => result,
                    });
                }
                Ending::Rejected(..) | Ending::Done => return Poll::Pending,
            }
        };

        waiter.unregister();
        drop(this.alarm.take());
        drop(this.state.abort(port, crate::Error::Closed));
        Poll::Ready(Err(failure))
    }
}
