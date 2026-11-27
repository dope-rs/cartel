use super::Held;
use crate::{
    api,
    api::task::lease::Target as _,
    port::{Instance, Port, pool::access, requests},
    protocol::runtime::tx::poll,
    reply::Error,
};
use cartel_core::deadline;
use dope::core::driver::schedule::clock::timer;
use dope_fiber::{abi, context, wait};
use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

pub(super) enum End {
    Commit,
    Rollback,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Phase {
    Empty = 0,
    Fresh = Active::Fresh as u8,
    Holding = Active::Holding as u8,
    Encoded = Active::Encoded as u8,
    Receiving = Active::Receiving as u8,
    Succeeded = Active::Succeeded as u8,
    Failed = Active::Failed as u8,
    Rejected = 7,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Active {
    Fresh = 1,
    Holding = 2,
    Encoded = 3,
    Receiving = 4,
    Succeeded = 5,
    Failed = 6,
}

union Values<'port, 'd, const ID: u8> {
    holding: ManuallyDrop<(access::Transaction<'d, ID>, End)>,
    request: ManuallyDrop<
        api::task::raw::Values<
            std::convert::Infallible,
            (
                access::Transaction<'d, ID>,
                requests::Complete<'d>,
                requests::Boundary,
            ),
            crate::port::pool::slot::raw::Receiving<'port, 'd, access::Finalizing<'d, ID>, (), 0>,
            std::convert::Infallible,
        >,
    >,
    succeeded: access::Finalizing<'d, ID>,
    failed: ManuallyDrop<(access::Finalizing<'d, ID>, Error<'d, ID>)>,
    rejected: (access::Transaction<'d, ID>, timer::Exhausted),
}

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Finish<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8>
where
    I: Instance<Queries: 'd> + 'd,
{
    client: api::Context<'app, 'port, 'd, B, I, ID>,
    phase: Phase,
    value: Values<'port, 'd, ID>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8> Finish<'app, 'port, 'd, B, I, ID>
where
    I: Instance<Queries: 'd> + 'd,
{
    pub(super) fn new(lease: Held<'app, 'port, 'd, B, I, ID>, end: End) -> Self {
        let client = lease.client();
        let reserved = client.port.deadline.into_parts().0.try_alarm();
        let target = lease.settle();
        match reserved {
            Ok(alarm) => Self {
                client,
                phase: Phase::Fresh,
                value: Values {
                    holding: ManuallyDrop::new((target, end)),
                },
                alarm: MaybeUninit::new(alarm),
                waiter: wait::Waiter::new(),
            },
            Err(error) => Self {
                client,
                phase: Phase::Rejected,
                value: Values {
                    rejected: (target, error),
                },
                alarm: MaybeUninit::uninit(),
                waiter: wait::Waiter::new(),
            },
        }
    }
}

mod raw {
    use super::*;

    impl<'port, 'd, const ID: u8> Values<'port, 'd, ID> {
        // The consumed tag selects the sole live value in this exclusive loan.
        unsafe fn cancel<I: Instance>(&mut self, phase: Phase, port: &Port<'d, I, ID>) {
            match phase {
                Phase::Fresh | Phase::Holding => {
                    unsafe { self.holding.0.abort(port, crate::Error::Closed) };
                }
                Phase::Encoded => {
                    let (target, frame, _) = unsafe { &mut *self.request.encoded };
                    unsafe { ptr::drop_in_place(frame) };
                    target.abort(port, crate::Error::Closed);
                }
                Phase::Receiving => {
                    let (target, _, _, registration) = unsafe { &mut *self.request.receiving };
                    target.abort(port, crate::Error::Closed);
                    unsafe { ptr::read(registration) }.retire();
                }
                Phase::Succeeded => {
                    unsafe { self.succeeded.abort(port, crate::Error::Closed) };
                }
                Phase::Failed => {
                    let (target, error) = unsafe { &mut *self.failed };
                    target.abort(port, crate::Error::Closed);
                    unsafe { ptr::drop_in_place(error) };
                }
                Phase::Rejected => {
                    unsafe { self.rejected.0.abort(port, crate::Error::Closed) };
                }
                Phase::Empty => {}
            }
        }
    }

    #[pin_project::pinned_drop]
    impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8> PinnedDrop
        for Finish<'app, 'port, 'd, B, I, ID>
    where
        I: Instance<Queries: 'd> + 'd,
    {
        fn drop(self: Pin<&mut Self>) {
            let this = self.project();
            let phase = mem::replace(this.phase, Phase::Empty);
            unsafe { this.value.cancel(phase, this.client.port) };
            match phase {
                Phase::Rejected | Phase::Empty => {}
                _ => unsafe { this.alarm.assume_init_drop() },
            }
        }
    }

    impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8> abi::Fiber<'d>
        for Finish<'app, 'port, 'd, B, I, ID>
    where
        I: Instance<Queries: 'd> + 'd,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let client = *this.client;
            let port = client.port;
            let waiter = this.waiter.as_ref();

            if let Phase::Rejected = *this.phase {
                let (target, error) = unsafe { this.value.rejected };
                *this.phase = Phase::Empty;
                let cause = crate::Error::Deadline(error);
                target.abort(port, cause);
                waiter.unregister();
                return Poll::Ready(Err(cause.into()));
            }

            // SAFETY: the sealed one-shot PollCall/Task and generated affine
            // await boundary excludes Empty. The constructor failure above
            // excludes Rejected. The remaining stored tags are exactly Active.
            let mut active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
            let failure = 'failed: loop {
                let wake = cx.as_ref().completion();
                let now = cx.as_mut().driver().driver_ref().clock().now();
                let alarm = unsafe { this.alarm.assume_init_ref() };
                let expired = match active {
                    Active::Fresh => {
                        *this.phase = Phase::Holding;
                        active = Active::Holding;
                        alarm.arm_and_poll(now.clamp_add(port.deadline.window), now, wake)
                    }
                    _ => alarm.poll(now, wake),
                };
                if expired.is_ready() {
                    let point = match active {
                        Active::Encoded => deadline::RequestPhase::Admission,
                        Active::Receiving => deadline::RequestPhase::Response,
                        _ => deadline::RequestPhase::Settlement,
                    };
                    let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
                    *this.phase = Phase::Empty;
                    unsafe { this.alarm.assume_init_drop() };
                    let failure = match active {
                        Active::Fresh | Active::Holding => {
                            unsafe { this.value.holding.0.abort(port, cause) };
                            cause.into()
                        }
                        Active::Encoded => {
                            let (target, frame, _) = unsafe { &mut *this.value.request.encoded };
                            unsafe { ptr::drop_in_place(frame) };
                            target.abort(port, crate::Error::Closed);
                            cause.into()
                        }
                        Active::Receiving => {
                            let (target, _, _, registration) =
                                unsafe { &mut *this.value.request.receiving };
                            unsafe { ptr::read(registration) }.retire();
                            target.abort(port, cause);
                            cause.into()
                        }
                        Active::Succeeded => {
                            unsafe { this.value.succeeded.abort(port, cause) };
                            cause.into()
                        }
                        Active::Failed => {
                            let (target, error) = unsafe { &mut *this.value.failed };
                            target.abort(port, cause);
                            unsafe { ptr::read(error) }
                        }
                    };
                    waiter.unregister();
                    return Poll::Ready(Err(failure));
                }

                let (target, first) = 'settlement: {
                    let receiving = match active {
                        Active::Fresh | Active::Holding => {
                            let (target, end) = unsafe { &*this.value.holding };
                            if let Err(error) = ready!(port.poll_idle(*target, waiter, cx.as_mut()))
                            {
                                break 'failed error;
                            }
                            let (request, boundary) = match end {
                                End::Commit => (
                                    api::request::Request::raw("COMMIT"),
                                    requests::Boundary::Commit,
                                ),
                                End::Rollback => (
                                    api::request::Request::raw("ROLLBACK"),
                                    requests::Boundary::Close,
                                ),
                            };
                            let frame = match request.encode(port, ()) {
                                Ok(frame) => frame,
                                Err(error) => break 'failed error.into(),
                            };
                            this.value.request = ManuallyDrop::new(api::task::raw::Values {
                                encoded: ManuallyDrop::new((*target, frame, boundary)),
                            });
                            *this.phase = Phase::Encoded;
                            active = Active::Encoded;
                            continue 'failed;
                        }
                        Active::Encoded => {
                            let receiving = match ready!(unsafe {
                                crate::port::pool::slot::raw::register::<
                                    B,
                                    I,
                                    std::convert::Infallible,
                                    access::Transaction<'d, ID>,
                                    requests::Boundary,
                                    access::Finalizing<'d, ID>,
                                    std::convert::Infallible,
                                    ID,
                                    0,
                                >(
                                    &client, &mut *this.value.request, cx.as_mut(), waiter
                                )
                            }) {
                                Ok(receiving) => receiving,
                                Err(error) => break 'failed error,
                            };
                            *this.phase = Phase::Receiving;
                            receiving
                        }
                        Active::Receiving => unsafe { &mut *this.value.request.receiving },
                        Active::Succeeded => {
                            break 'settlement (unsafe { this.value.succeeded }, None);
                        }
                        Active::Failed => {
                            let (target, error) = unsafe { &mut *this.value.failed };
                            break 'settlement (*target, Some(error));
                        }
                    };
                    let (target, _, _, registration) = receiving;
                    let wake = cx.as_ref().completion();
                    let outcome =
                        ready!(registration.poll_unit(cx.as_mut().region_token(), Some(wake)))
                            .map_err(Error::from);
                    let target = *target;
                    unsafe { ptr::read(registration) }.retire();
                    *this.phase = Phase::Empty;
                    match outcome {
                        Ok(()) => {
                            this.value.succeeded = target;
                            *this.phase = Phase::Succeeded;
                            active = Active::Succeeded;
                        }
                        Err(error) => {
                            this.value.failed = ManuallyDrop::new((target, error));
                            *this.phase = Phase::Failed;
                            active = Active::Failed;
                        }
                    }
                    continue 'failed;
                };

                let disposition = ready!(port.shared.poll_settled(target.0, waiter, cx.as_ref()));
                *this.phase = Phase::Empty;
                let result = match disposition {
                    Ok(mode) => {
                        waiter.unregister();
                        unsafe { this.alarm.assume_init_drop() };
                        match mode {
                            poll::Disposition::Reusable => Ok(()),
                            poll::Disposition::Lost => Err(crate::Error::Closed.into()),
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
            unsafe { this.value.cancel(phase, port) };
            Poll::Ready(Err(failure))
        }
    }
}
