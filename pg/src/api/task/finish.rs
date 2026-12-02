pub(in crate::api) mod raw {
    use crate::{
        api::{self, task::lease},
        port::{
            self, Instance,
            pool::{access, slot::raw as admission},
            requests,
        },
        protocol::runtime::tx::poll,
        reply::Error,
    };
    use cartel_core::deadline;
    use dope::core::driver::schedule::clock::timer;
    use dope::core::executor::task::{self as fiber, wait};
    use dope::manifold::network::connection::egress::NonEmpty;
    use o3::buffer::pool::Span;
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

    pub(in crate::api) enum End {
        Commit,
        Rollback,
    }

    union Value<'port, 'd: 'port, const ID: u8> {
        initial: ManuallyDrop<(access::Transaction<'d, ID>, End)>,
        active: ManuallyDrop<
            admission::Transfer<
                (
                    access::Transaction<'d, ID>,
                    NonEmpty<Span>,
                    requests::Boundary,
                ),
                admission::Receiving<'port, 'd, access::Finalizing<'d, ID>, (), 0>,
            >,
        >,
        settled: access::Finalizing<'d, ID>,
        settle_failed: ManuallyDrop<(access::Finalizing<'d, ID>, Error<'d, ID>)>,
        rejected: ManuallyDrop<(access::Transaction<'d, ID>, timer::Exhausted)>,
    }

    #[pin_project::pin_project(PinnedDrop)]
    pub(in crate::api) struct Finish<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        const ID: u8,
    > {
        port: &'port port::Port<'d, I, ID>,
        phase: Phase,
        value: Value<'port, 'd, ID>,
        alarm: MaybeUninit<timer::Alarm<'d>>,
        #[pin]
        waiter: wait::Waiter<'app, 'd>,
    }

    pub(in crate::api) fn finish<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        const ID: u8,
    >(
        lease: lease::Lease<'app, 'port, 'd, I, access::Transaction<'d, ID>, ID>,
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

    // The selected field is live and no field loan survives this consuming transition.
    unsafe fn cancel<'port, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>(
        phase: Phase,
        value: &mut Value<'port, 'd, ID>,
        port: &port::Port<'d, I, ID>,
    ) {
        use lease::Target as _;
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
                let receiving = unsafe { &mut *value.active.receiving };
                receiving.0.abort(port, crate::Error::Closed);
                unsafe { ptr::read(&receiving.3) }.retire();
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
    impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> PinnedDrop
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

    impl<'app, 'port: 'app, 'd: 'port, I, const ID: u8> fiber::Fiber<'d>
        for Finish<'app, 'port, 'd, I, ID>
    where
        I: Instance<Queries: 'd> + 'd,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            use lease::Target as _;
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

            // Affine polling excludes Empty, and Rejected was handled above.
            // Finish's private transitions retain only its five live phases.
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
                            let (target, _, _, registration) =
                                unsafe { &mut *this.value.active.receiving };
                            unsafe { ptr::read(registration) }.retire();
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
                    let receiving = match phase {
                        Phase::Initial => {
                            let (target, end) = unsafe { &*this.value.initial };
                            if let Err(error) = ready!(port.poll_idle(*target, waiter, cx)) {
                                break 'failed error;
                            }
                            let (statement, boundary) = match end {
                                End::Commit => (
                                    api::request::Request::raw("COMMIT"),
                                    requests::Boundary::Commit,
                                ),
                                End::Rollback => (
                                    api::request::Request::raw("ROLLBACK"),
                                    requests::Boundary::Close,
                                ),
                            };
                            let target = *target;
                            let frame = match statement.encode(port, ()) {
                                Ok(frame) => frame,
                                Err(error) => break 'failed error.into(),
                            };
                            *this.value = Value {
                                active: ManuallyDrop::new(admission::Transfer {
                                    encoded: ManuallyDrop::new((target, frame, boundary)),
                                }),
                            };
                            *this.phase = Phase::Encoded;
                            continue 'failed;
                        }
                        Phase::Encoded => {
                            match ready!(unsafe {
                                admission::register::<
                                    I,
                                    access::Transaction<'d, ID>,
                                    Span,
                                    requests::Boundary,
                                    access::Finalizing<'d, ID>,
                                    ID,
                                    0,
                                >(
                                    port, &mut *this.value.active, cx, waiter
                                )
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
                    let (target, _, _, registration) = receiving;
                    let wake = cx.completion();
                    let outcome = ready!(registration.poll_unit(cx.region_token(), Some(wake)))
                        .map_err(Error::from);
                    let target = *target;
                    unsafe { ptr::read(registration) }.retire();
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

                let disposition = ready!(port.shared.poll_settled(target.0, waiter, cx));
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
            unsafe { cancel(phase, this.value, port) };
            Poll::Ready(Err(failure))
        }
    }
}
