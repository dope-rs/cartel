use crate::{
    api::{self, task::Budget, traits},
    port::{Instance, replies, requests},
    protocol::encode,
    reply::Error,
};
use cartel_core::{
    deadline,
    reply::{self, recv::Accepted},
};
use dope::{
    core::driver::{route::KeyTag, schedule::clock::timer},
    manifold::client::conn,
};
use dope_fiber::{abi, context, wait};
use o3::buffer::write::SpareExt as _;
use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Poll, ready},
};

use super::raw::{Received, Values};
use crate::port::pool::slot::raw::register;

struct Mode<const COPY: bool, const OPEN: bool>;

impl<const COPY: bool, const OPEN: bool> api::Sync for Mode<COPY, OPEN> {
    const BOUNDARY: requests::Boundary = if COPY {
        requests::Boundary::External
    } else if OPEN {
        requests::Boundary::Open
    } else {
        requests::Boundary::Close
    };
    const ACCEPTED: Accepted = if COPY {
        Accepted::Unit
    } else {
        Accepted::Payload
    };
}

#[repr(u8)]
enum Phase {
    Empty,
    Encoded,
    Receiving,
    Failed,
}

enum Finishing {
    Opening,
    Response,
}

pub(in crate::api) struct Stream<
    'app,
    'port: 'app,
    'd: 'port,
    B: ?Sized,
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
> {
    client: api::Context<'app, 'port, 'd, B, I, ID>,
    phase: Phase,
    value: Values<
        Infallible,
        (
            D,
            requests::Complete<'d>,
            PhantomData<fn() -> Mode<COPY, OPEN>>,
        ),
        Received<'port, 'd, conn::Id<'d, KeyTag<ID>>>,
        crate::Error,
    >,
    budget: Budget<'d>,
    item: PhantomData<fn() -> T>,
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    B: ?Sized,
    I,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
> Stream<'app, 'port, 'd, B, I, D, T, ID, COPY, OPEN>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
{
    pub(in crate::api) fn new(
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        encoded: Result<requests::Complete<'d>, crate::Error>,
        clock: impl Into<Budget<'d>>,
    ) -> Self {
        let budget = clock.into();
        match encoded {
            Ok(frame) => Self {
                client,
                phase: Phase::Encoded,
                value: Values {
                    encoded: ManuallyDrop::new((target, frame, PhantomData)),
                },
                budget,
                item: PhantomData,
            },
            Err(error) => Self {
                client,
                phase: Phase::Failed,
                value: Values { failed: error },
                budget,
                item: PhantomData,
            },
        }
    }

    fn try_alarm<const EOF: bool>(&self) -> Result<Option<timer::Alarm<'d>>, timer::Exhausted> {
        match self.phase {
            Phase::Failed => Ok(None),
            Phase::Empty if EOF => Ok(None),
            _ => self.budget.timer.try_alarm().map(Some),
        }
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    B: ?Sized,
    I,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
> traits::sealed::Sealed for Stream<'app, 'port, 'd, B, I, D, T, ID, COPY, OPEN>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
{
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, D, T, const ID: u8, const OPEN: bool>
    traits::Stream<'d, ID> for Stream<'app, 'port, 'd, B, I, D, T, ID, false, OPEN>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Item = T;

    fn next(&mut self) -> impl abi::Fiber<'d, Output = Result<Option<T>, Error<'d, ID>>> + '_ {
        Operation::new(self.try_alarm::<true>(), self, ())
    }
}

#[pin_project::pin_project]
struct Operation<'target, 'd, S, A = ()> {
    stream: S,
    action: A,
    deadline: Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
    #[pin]
    waiter: wait::Waiter<'target, 'd>,
}

impl<'target, 'd, S, A> Operation<'target, 'd, S, A> {
    fn new(
        deadline: Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
        stream: S,
        action: A,
    ) -> Self {
        Self {
            stream,
            action,
            deadline,
            waiter: wait::Waiter::new(),
        }
    }
}

mod raw {
    use super::*;
    use std::ptr;

    unsafe fn receive<
        'slot,
        'target,
        'port: 'target + 'slot,
        'd: 'port,
        B: ?Sized,
        I,
        D,
        const ID: u8,
        const COPY: bool,
        const OPEN: bool,
    >(
        client: &api::Context<'_, 'port, 'd, B, I, ID>,
        phase: &mut Phase,
        value: &'slot mut Values<
            Infallible,
            (
                D,
                requests::Complete<'d>,
                PhantomData<fn() -> Mode<COPY, OPEN>>,
            ),
            Received<'port, 'd, conn::Id<'d, KeyTag<ID>>>,
            crate::Error,
        >,
        cx: Pin<&mut context::Context<'_, 'd>>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<&'slot mut Received<'port, 'd, conn::Id<'d, KeyTag<ID>>>, Error<'d, ID>>>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        let storage = ptr::from_mut(value);
        match *phase {
            Phase::Encoded => {
                // SAFETY: phase and storage are disjoint fields of the same exclusively borrowed Stream.
                match ready!(unsafe {
                    register::<
                        B,
                        I,
                        Infallible,
                        D,
                        PhantomData<fn() -> Mode<COPY, OPEN>>,
                        (),
                        crate::Error,
                        ID,
                        0,
                    >(client, &mut *storage, cx, waiter)
                }) {
                    Ok(receiving) => {
                        *phase = Phase::Receiving;
                        Poll::Ready(Ok(receiving))
                    }
                    Err(error) => {
                        // SAFETY: failed admission retained this exact initialized Encoded field.
                        unsafe { ptr::drop_in_place(&mut *(*storage).encoded) };
                        *phase = Phase::Empty;
                        Poll::Ready(Err(error))
                    }
                }
            }
            Phase::Receiving => {
                // SAFETY: this same Stream's phase proves the receiving field is initialized.
                Poll::Ready(Ok(unsafe { &mut *(*storage).receiving }))
            }
            Phase::Failed => {
                // SAFETY: Failed owns the exact Copy constructor error.
                let error = unsafe { (*storage).failed };
                *phase = Phase::Empty;
                Poll::Ready(Err(error.into()))
            }
            Phase::Empty => Poll::Ready(Err(crate::Error::Closed.into())),
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I,
        D,
        T,
        const ID: u8,
        const COPY: bool,
        const OPEN: bool,
    > Stream<'app, 'port, 'd, B, I, D, T, ID, COPY, OPEN>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn check_deadline(
            &mut self,
            alarm: &mut Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
            waiter: Pin<&wait::Waiter<'_, 'd>>,
            mut cx: Pin<&mut context::Context<'_, 'd>>,
        ) -> Result<bool, Error<'d, ID>> {
            let mut cause = match alarm {
                Ok(Some(timer)) => {
                    if self.budget.poll_expired(timer, cx.as_mut()).is_pending() {
                        return Ok(true);
                    }
                    let phase = match self.phase {
                        Phase::Receiving => deadline::RequestPhase::Response,
                        _ => deadline::RequestPhase::Admission,
                    };
                    crate::Error::RequestTimeout(deadline::Elapsed::new(phase))
                }
                Err(error) => crate::Error::Deadline(*error),
                Ok(None) => {
                    if matches!(self.phase, Phase::Failed) {
                        // SAFETY: Failed owns the original Copy constructor error.
                        let error = unsafe { self.value.failed };
                        self.phase = Phase::Empty;
                        return Err(error.into());
                    }
                    return Ok(false);
                }
            };
            waiter.unregister();
            match self.phase {
                Phase::Encoded => {
                    // SAFETY: the selected field owns the original encoded frame.
                    unsafe { ptr::drop_in_place(&mut *self.value.encoded) };
                    self.phase = Phase::Empty;
                }
                Phase::Receiving => {
                    // SAFETY: phase selects this initialized field; no Slot loan survives.
                    let receiving = unsafe { &mut *self.value.receiving };
                    let connection = receiving.0;
                    // SAFETY: this phase owns the one non-Copy registration.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    let reconnect = if COPY {
                        registration.retire();
                        true
                    } else {
                        registration.retire_order(cx.as_mut().region_token())
                            == reply::order::State::Linked
                    };
                    self.phase = Phase::Empty;
                    if reconnect {
                        self.client.port.shared.reconnect(connection, cause);
                    }
                }
                Phase::Failed => {
                    // SAFETY: constructor error precedes later admission failures.
                    cause = unsafe { self.value.failed };
                    self.phase = Phase::Empty;
                }
                Phase::Empty => {}
            }
            *alarm = Ok(None);
            Err(cause.into())
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I,
        D,
        T,
        const ID: u8,
        const COPY: bool,
        const OPEN: bool,
    > Drop for Stream<'app, 'port, 'd, B, I, D, T, ID, COPY, OPEN>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn drop(&mut self) {
            match self.phase {
                Phase::Encoded => {
                    // SAFETY: only this active field owns a request frame.
                    unsafe { ptr::drop_in_place(&mut *self.value.encoded) };
                }
                Phase::Receiving => {
                    // SAFETY: phase proves the exact original receiving field.
                    let receiving = unsafe { &mut *self.value.receiving };
                    if COPY {
                        self.client
                            .port
                            .shared
                            .reconnect(receiving.0, crate::Error::Closed);
                    }
                    // SAFETY: destruction consumes this registration once.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                }
                Phase::Failed | Phase::Empty => {}
            }
        }
    }

    impl<
        'borrow,
        'app,
        'port: 'app + 'borrow,
        'd: 'port,
        B: ?Sized,
        I,
        D,
        T,
        const ID: u8,
        const OPEN: bool,
    > abi::Fiber<'d>
        for Operation<
            'borrow,
            'd,
            &'borrow mut Stream<'app, 'port, 'd, B, I, D, T, ID, false, OPEN>,
        >
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
        T: From<replies::Payload<'port, 'd>>,
    {
        type Output = Result<Option<T>, Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            if !this
                .stream
                .check_deadline(this.deadline, waiter, cx.as_mut())?
            {
                return Poll::Ready(Ok(None));
            }
            let Stream {
                client,
                phase,
                value,
                ..
            } = &mut **this.stream;
            // SAFETY: these disjoint fields are exclusively borrowed from the same Stream.
            let receiving = match ready!(unsafe {
                receive::<B, I, D, ID, false, OPEN>(client, phase, value, cx.as_mut(), waiter)
            }) {
                Ok(receiving) => receiving,
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let wake = cx.as_ref().completion();
            let result = match ready!(
                receiving
                    .3
                    .poll_stream::<Error<'d, ID>>(cx.as_mut().region_token(), Some(wake),)
            ) {
                Ok(Some(node)) => {
                    let item = T::from(replies::Payload::from_node(node));
                    *this.deadline = Ok(None);
                    return Poll::Ready(Ok(Some(item)));
                }
                Ok(None) => Ok(None),
                Err(error) => Err(error),
            };
            // SAFETY: EOF or error consumes only this active registration; no Slot loan survives.
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *phase = Phase::Empty;
            *this.deadline = Ok(None);
            Poll::Ready(result)
        }
    }

    impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, D, const ID: u8> traits::Sink<'d, ID>
        for Stream<'app, 'port, 'd, B, I, D, (), ID, true, false>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn write<'a>(
            &'a mut self,
            chunk: &'a [u8],
        ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'a {
            Operation::new(self.try_alarm::<false>(), self, chunk)
        }

        fn cancel(mut self) {
            match self.phase {
                Phase::Encoded => {
                    // SAFETY: this phase owns the initialized encoded frame.
                    unsafe { ptr::drop_in_place(&mut *self.value.encoded) };
                    self.phase = Phase::Empty;
                }
                Phase::Receiving => {
                    // SAFETY: the active field owns the connection identity and registration.
                    let receiving = unsafe { &mut *self.value.receiving };
                    let connection = receiving.0;
                    // SAFETY: cancellation consumes this registration once.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    self.phase = Phase::Empty;
                    self.client
                        .port
                        .shared
                        .reconnect(connection, crate::Error::Closed);
                }
                Phase::Failed | Phase::Empty => {}
            }
        }

        fn finish(self) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
            Operation::new(self.try_alarm::<false>(), self, Finishing::Opening)
        }
    }

    impl<'borrow, 'app, 'port: 'app + 'borrow, 'd: 'port, B: ?Sized, I, D, const ID: u8>
        abi::Fiber<'d>
        for Operation<
            'borrow,
            'd,
            &'borrow mut Stream<'app, 'port, 'd, B, I, D, (), ID, true, false>,
            &'borrow [u8],
        >
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            this.stream
                .check_deadline(this.deadline, waiter, cx.as_mut())?;
            let Stream {
                client,
                phase,
                value,
                ..
            } = &mut **this.stream;
            // SAFETY: these disjoint fields retain the same exclusive Stream ownership.
            let receiving = match ready!(unsafe {
                receive::<B, I, D, ID, true, false>(client, phase, value, cx.as_mut(), waiter)
            }) {
                Ok(receiving) => receiving,
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let result = 'write: {
                if let Poll::Ready(outcome) =
                    receiving.3.poll_unit(cx.as_mut().region_token(), None)
                {
                    let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                    let connection = receiving.0;
                    // SAFETY: terminal observation completed; no Slot loan survives.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    *phase = Phase::Empty;
                    client
                        .port
                        .shared
                        .reconnect(connection, crate::Error::Closed);
                    break 'write match outcome {
                        Err(error) => Err(error),
                        Ok(()) => Err(crate::Error::Closed.into()),
                    };
                }
                if let Err(error) = api::check_open(*client) {
                    break 'write Err(error);
                }
                let mut span = match requests::try_acquire(&client.port.requests) {
                    Ok(span) => span,
                    Err(error) => break 'write Err(error.into()),
                };
                let mut writer = encode::Writer(span.spare());
                let encoded = writer.copy_data(this.action);
                writer.0.commit();
                if let Err(error) = encoded {
                    break 'write Err(crate::Error::from(error).into());
                }
                let frame = match requests::Body::from(span).try_complete() {
                    Ok(frame) => frame,
                    Err(error) => break 'write Err(error.into()),
                };
                break 'write client
                    .port
                    .try_enqueue(receiving.0, frame, cx.as_mut().region_token())
                    .map_err(Error::from);
            };
            *this.deadline = Ok(None);
            Poll::Ready(result)
        }
    }

    impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, D, const ID: u8> abi::Fiber<'d>
        for Operation<'app, 'd, Stream<'app, 'port, 'd, B, I, D, (), ID, true, false>, Finishing>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            this.stream
                .check_deadline(this.deadline, waiter, cx.as_mut())?;
            let Stream {
                client,
                phase,
                value,
                ..
            } = this.stream;
            // SAFETY: the owned Stream keeps these disjoint fields exclusively borrowed.
            let receiving = match ready!(unsafe {
                receive::<B, I, D, ID, true, false>(client, phase, value, cx.as_mut(), waiter)
            }) {
                Ok(receiving) => receiving,
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let result = 'finish: {
                let wake = cx.as_ref().completion();
                if let Poll::Ready(outcome) = receiving
                    .3
                    .poll_unit(cx.as_mut().region_token(), Some(wake))
                {
                    let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                    let connection = receiving.0;
                    // SAFETY: terminal observation completed; no Slot loan survives.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    *phase = Phase::Empty;
                    if matches!(*this.action, Finishing::Opening) {
                        client
                            .port
                            .shared
                            .reconnect(connection, crate::Error::Closed);
                    }
                    break 'finish outcome;
                }
                if matches!(*this.action, Finishing::Opening) {
                    if let Err(error) = api::check_open(*client) {
                        break 'finish Err(error);
                    }
                    if let Err(error) = client
                        .port
                        .try_sync(receiving.0, cx.as_mut().region_token())
                    {
                        break 'finish Err(error.into());
                    }
                    *this.action = Finishing::Response;
                }
                return Poll::Pending;
            };
            *this.deadline = Ok(None);
            Poll::Ready(result)
        }
    }
}
