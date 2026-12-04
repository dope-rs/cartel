use crate::{
    api::{
        request,
        task::lease::{Lease, Target as _},
    },
    port::{
        self, Instance,
        ready::targets::{Finalizing, Transaction},
        replies::groups::Collector,
        requests,
        sessions::peers::Settlement,
    },
    reply::Error,
};
use cartel_core::deadline;
use dope::{
    core::{
        driver::schedule::clock::timer,
        executor::task::{Fiber, context::PollCall, wait},
    },
    manifold::network::conn::egress::NonEmpty,
};
use o3::{base::cell::region, buffer::pool::Span, depot::arena::pool};
use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

#[derive(Clone, Copy)]
#[repr(u8)]
enum Phase {
    Empty,
    Initial,
    Encoded,
    Receiving,
    Settled,
    SettleFailed,
    Rejected,
}

pub(super) enum End {
    Commit,
    Rollback,
}

union Value<'port, 'd: 'port, const ID: u8> {
    initial: ManuallyDrop<(Transaction<'d, ID>, End)>,
    active: ManuallyDrop<
        port::raw::Transfer<
            (Transaction<'d, ID>, NonEmpty<Span>, requests::Boundary),
            port::raw::Receiving<
                'port,
                'd,
                Finalizing<'d, ID>,
                [pool::raw::Shared<'port, region::Value<region::Identity<'d, 1>, Collector>>; 0],
                0,
            >,
        >,
    >,
    settled: Finalizing<'d, ID>,
    settle_failed: ManuallyDrop<(Finalizing<'d, ID>, Error<'d, ID>)>,
    rejected: ManuallyDrop<(Transaction<'d, ID>, timer::Exhausted)>,
}

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>
{
    port: &'port port::Port<'d, I, ID>,
    phase: Phase,
    value: Value<'port, 'd, ID>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

pub(super) fn finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>(
    lease: Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>,
    end: End,
) -> Finish<'app, 'port, 'd, I, ID> {
    let port = lease.port;
    let reserved = port.deadline.into_parts().0.try_alarm();
    let target = lease.settle();
    match reserved {
        Ok(alarm) => Finish {
            port,
            phase: Phase::Initial,
            value: Value {
                initial: ManuallyDrop::new((target, end)),
            },
            alarm: MaybeUninit::new(alarm),
            waiter: wait::Waiter::new(),
        },
        Err(error) => Finish {
            port,
            phase: Phase::Rejected,
            value: Value {
                rejected: ManuallyDrop::new((target, error)),
            },
            alarm: MaybeUninit::uninit(),
            waiter: wait::Waiter::new(),
        },
    }
}

unsafe fn cancel<'port, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>(
    phase: Phase,
    value: &mut Value<'port, 'd, ID>,
    port: &port::Port<'d, I, ID>,
) {
    match phase {
        Phase::Initial => {
            let target = unsafe { value.initial.0 };
            unsafe { ManuallyDrop::drop(&mut value.initial) };
            target.abort(port, crate::Error::Closed);
        }
        Phase::Encoded => {
            let target = unsafe { value.active.encoded.0 };
            unsafe { ManuallyDrop::drop(&mut value.active.encoded) };
            target.abort(port, crate::Error::Closed);
        }
        Phase::Receiving => {
            let active = unsafe { &mut *value.active.receiving };
            active.target.abort(port, crate::Error::Closed);
            unsafe { ptr::read(&active.terminal) }.retire();
        }
        Phase::Settled => unsafe { value.settled }.abort(port, crate::Error::Closed),
        Phase::SettleFailed => {
            let (target, error) = unsafe { &mut *value.settle_failed };
            target.abort(port, crate::Error::Closed);
            unsafe { ptr::drop_in_place(error) };
        }
        Phase::Rejected => {
            unsafe { value.rejected.0 }.abort(port, crate::Error::Closed);
            unsafe { ManuallyDrop::drop(&mut value.rejected) };
        }
        Phase::Empty => {}
    }
}

#[pin_project::pinned_drop]
impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8> PinnedDrop
    for Finish<'app, 'port, 'd, I, ID>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        let phase = mem::replace(this.phase, Phase::Empty);
        unsafe { cancel(phase, this.value, *this.port) };
        if !matches!(phase, Phase::Empty | Phase::Rejected) {
            unsafe { this.alarm.assume_init_drop() };
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, const ID: u8> Fiber<'d> for Finish<'app, 'port, 'd, I, ID>
where
    I: Instance<Queries: 'd>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();

        if let Phase::Rejected = *this.phase {
            let (target, error) = unsafe { *this.value.rejected };
            *this.phase = Phase::Empty;
            let cause = crate::Error::Deadline(error);
            target.abort(port, cause);
            waiter.unregister();
            return Poll::Ready(Err(cause.into()));
        }

        let failure = 'failed: loop {
            let phase = *this.phase;
            let alarm = unsafe { this.alarm.assume_init_ref() };
            let window = match phase {
                Phase::Initial => Some(&port.deadline.window),
                _ => None,
            };
            let expired = deadline::poll(alarm, window, cx);
            if expired.is_ready() {
                let point = match phase {
                    Phase::Encoded => deadline::RequestPhase::Admission,
                    Phase::Receiving => deadline::RequestPhase::Response,
                    _ => deadline::RequestPhase::Settlement,
                };
                let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
                *this.phase = Phase::Empty;
                unsafe { this.alarm.assume_init_drop() };
                let failure = match phase {
                    Phase::Initial => {
                        unsafe { this.value.initial.0.abort(port, cause) };
                        cause.into()
                    }
                    Phase::Encoded => {
                        let (target, frame, _) = unsafe { &mut *this.value.active.encoded };
                        unsafe { ptr::drop_in_place(frame) };
                        target.abort(port, crate::Error::Closed);
                        cause.into()
                    }
                    Phase::Receiving => {
                        let port::raw::Receiving {
                            target,
                            terminal: entry,
                            ..
                        } = unsafe { &mut *this.value.active.receiving };
                        unsafe { ptr::read(entry) }.retire();
                        target.abort(port, cause);
                        cause.into()
                    }
                    Phase::Settled => {
                        unsafe { this.value.settled.abort(port, cause) };
                        cause.into()
                    }
                    _ => {
                        // SAFETY: the remaining live phase owns the target and first error.
                        let (target, error) = unsafe { &mut *this.value.settle_failed };
                        target.abort(port, cause);
                        unsafe { ptr::read(error) }
                    }
                };
                waiter.unregister();
                return Poll::Ready(Err(failure));
            }

            let (target, first) = 'settlement: {
                let active = match phase {
                    Phase::Initial => {
                        let (target, end) = unsafe { &*this.value.initial };
                        if let Err(error) = ready!(port.poll_idle(*target, waiter, cx)) {
                            break 'failed error;
                        }
                        let (stmt, boundary) = match end {
                            End::Commit => {
                                (request::Request::raw("COMMIT"), requests::Boundary::Commit)
                            }
                            End::Rollback => {
                                (request::Request::raw("ROLLBACK"), requests::Boundary::Close)
                            }
                        };
                        let target = *target;
                        let frame = match stmt.encode(&port.requests.frames, ()) {
                            Ok(frame) => frame,
                            Err(error) => break 'failed error.into(),
                        };
                        *this.value = Value {
                            active: ManuallyDrop::new(port::raw::Transfer {
                                encoded: ManuallyDrop::new((target, frame, boundary)),
                            }),
                        };
                        *this.phase = Phase::Encoded;
                        continue 'failed;
                    }
                    Phase::Encoded => {
                        match ready!(unsafe {
                            port::raw::register::<
                                I,
                                Transaction<'d, ID>,
                                Span,
                                requests::Boundary,
                                Finalizing<'d, ID>,
                                ID,
                                0,
                            >(port, &mut *this.value.active, cx, waiter)
                        }) {
                            Ok(()) => {
                                *this.phase = Phase::Receiving;
                                waiter.unregister();
                            }
                            Err(error) => {
                                *this.phase = Phase::Empty;
                                unsafe { cancel(Phase::Encoded, this.value, port) };
                                break 'failed error;
                            }
                        };
                        unsafe { &mut *this.value.active.receiving }
                    }
                    Phase::Receiving => unsafe { &mut *this.value.active.receiving },
                    Phase::Settled => {
                        break 'settlement (unsafe { this.value.settled }, None);
                    }
                    _ => {
                        // SAFETY: the remaining live phase owns the target and first error.
                        let (target, error) = unsafe { &mut *this.value.settle_failed };
                        break 'settlement (*target, Some(error));
                    }
                };
                let port::raw::Receiving {
                    target,
                    terminal: entry,
                    ..
                } = active;
                let wake = cx.completion();
                let outcome =
                    ready!(entry.poll_unit(cx.region_token(), Some(wake))).map_err(Error::from);
                let target = *target;
                unsafe { ptr::read(entry) }.retire();
                match outcome {
                    Ok(()) => {
                        this.value.settled = target;
                        *this.phase = Phase::Settled;
                    }
                    Err(error) => {
                        this.value.settle_failed = ManuallyDrop::new((target, error));
                        *this.phase = Phase::SettleFailed;
                    }
                }
                continue 'failed;
            };

            let outcome = ready!(port.shared.poll_settled(target.0, waiter, cx));
            *this.phase = Phase::Empty;
            let result = match outcome {
                Ok(mode) => {
                    waiter.unregister();
                    unsafe { this.alarm.assume_init_drop() };
                    match mode {
                        Settlement::Reusable => Ok(()),
                        Settlement::Lost => Err(crate::Error::Closed.into()),
                    }
                }
                Err(error) => {
                    waiter.unregister();
                    unsafe { this.alarm.assume_init_drop() };
                    target.abort(port, crate::Error::Closed);
                    Err(Error::Wait(error))
                }
            };
            return Poll::Ready(match first {
                Some(error) => Err(unsafe { ptr::read(error) }),
                None => result,
            });
        };

        waiter.unregister();
        unsafe { this.alarm.assume_init_drop() };
        let phase = mem::replace(this.phase, Phase::Empty);
        unsafe { cancel(phase, this.value, port) };
        Poll::Ready(Err(failure))
    }
}
