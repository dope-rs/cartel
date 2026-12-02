use crate::{
    api::{self, task::Due, traits},
    port::{Instance, replies, requests},
    protocol::encode,
    reply::Error,
};
use cartel_core::{
    deadline,
    reply::{self, recv::Accepted},
};
use dope::core::executor::task::{self as fiber, wait};
use dope::{
    core::driver::{route::KeyTag, schedule::clock::timer},
    manifold::client::conn,
};
use o3::buffer::write::{self, SpareExt as _};
use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
    task::{Poll, ready},
};

use super::raw::{Phase, Values};
use dope::manifold::network::connection::egress::NonEmpty;
use o3::buffer::pool::Span;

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

enum Finishing {
    Opening,
    Response,
}

pub struct Stream<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B: crate::schema::Wire = Span,
> {
    port: &'port crate::port::Port<'d, I, ID>,
    phase: Phase,
    value: Values<
        (D, NonEmpty<B>, PhantomData<fn() -> Mode<COPY, OPEN>>),
        crate::port::pool::slot::raw::Receiving<'port, 'd, conn::Id<'d, KeyTag<ID>>, (), 0>,
    >,
    _bound: dope::core::client::Bound<'app, 'd, &'port crate::port::Port<'d, I, ID>>,
    budget: Due<'d>,
    item: PhantomData<fn() -> T>,
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B: crate::schema::Wire,
> Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
{
    fn try_alarm<const EOF: bool>(&self) -> Result<Option<timer::Alarm<'d>>, timer::Exhausted> {
        match self.phase {
            Phase::Failed => Ok(None),
            Phase::Empty if EOF => Ok(None),
            _ => self.port.deadline.into_parts().0.try_alarm().map(Some),
        }
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B: crate::schema::Wire,
> traits::sealed::Sealed for Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
{
}

impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const OPEN: bool, B: crate::schema::Wire>
    traits::Stream<'d, ID> for Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: crate::api::Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Item = T;

    fn next(&mut self) -> impl fiber::Fiber<'d, Output = Result<Option<T>, Error<'d, ID>>> + '_ {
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

    impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const COPY: bool, const OPEN: bool>
        Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        pub(in crate::api) fn new(
            port: &'port crate::port::Port<'d, I, ID>,
            bound: dope::core::client::Bound<'app, 'd, &'port crate::port::Port<'d, I, ID>>,
            target: D,
            statement: api::request::Request<'_>,
            frame: impl api::request::Frame,
            clock: impl Into<Due<'d>>,
        ) -> Self {
            let encoded = statement.encode(port, frame);
            Self::encoded(port, bound, target, encoded, clock)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I,
        D,
        T,
        const ID: u8,
        const COPY: bool,
        const OPEN: bool,
        B: crate::schema::Wire,
    > Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn encoded(
            port: &'port crate::port::Port<'d, I, ID>,
            bound: dope::core::client::Bound<'app, 'd, &'port crate::port::Port<'d, I, ID>>,
            target: D,
            result: Result<NonEmpty<B>, crate::Error>,
            clock: impl Into<Due<'d>>,
        ) -> Self {
            // Acquired's alarm is released after encoding and Params Drop.
            let budget = clock.into();
            match result {
                Ok(frame) => Self {
                    port,
                    phase: Phase::Encoded,
                    value: Values {
                        active: ManuallyDrop::new(crate::port::pool::slot::raw::Transfer {
                            encoded: ManuallyDrop::new((target, frame, PhantomData)),
                        }),
                    },
                    _bound: bound,
                    budget,
                    item: PhantomData,
                },
                Err(error) => Self {
                    port,
                    phase: Phase::Failed,
                    value: Values { failed: error },
                    _bound: bound,
                    budget,
                    item: PhantomData,
                },
            }
        }

        pub(in crate::api) fn typed<Q, GroupPath, ItemPath, F>(
            port: &'port crate::port::Port<'d, I, ID>,
            bound: dope::core::client::Bound<'app, 'd, &'port crate::port::Port<'d, I, ID>>,
            target: D,
            params: Q::Params<'_>,
            frame: F,
            clock: impl Into<Due<'d>>,
        ) -> Self
        where
            Q: crate::schema::TypedQuery,
            F: api::request::Frame<Body<Q> = B>,
            <I::Queries as crate::schema::QuerySet>::Groups:
                crate::schema::groups::List<(Q, GroupPath, ItemPath)>,
        {
            let encoded = api::request::Frame::typed::<Q, _, false>(frame, &port.requests, params);
            Self::encoded(port, bound, target, encoded, clock)
        }

        fn receive<'target>(
            &mut self,
            cx: &mut fiber::Context<'_, 'd>,
            waiter: Pin<&wait::Waiter<'target, 'd>>,
        ) -> Poll<Result<(), Error<'d, ID>>>
        where
            'port: 'target,
        {
            match self.phase {
                Phase::Failed => {
                    let error = unsafe { self.value.failed };
                    self.phase = Phase::Empty;
                    Poll::Ready(Err(error.into()))
                }
                Phase::Empty => Poll::Ready(Err(crate::Error::Closed.into())),
                Phase::Encoded => {
                    match ready!(unsafe {
                        crate::port::pool::slot::raw::register::<
                            I,
                            D,
                            B,
                            PhantomData<fn() -> Mode<COPY, OPEN>>,
                            conn::Id<'d, KeyTag<ID>>,
                            ID,
                            0,
                        >(self.port, &mut *self.value.active, cx, waiter)
                    }) {
                        Ok(()) => {
                            self.phase = Phase::Receiving;
                            waiter.unregister();
                            Poll::Ready(Ok(()))
                        }
                        Err(error) => {
                            self.phase = Phase::Empty;
                            unsafe { ManuallyDrop::drop(&mut (*self.value.active).encoded) };
                            Poll::Ready(Err(error))
                        }
                    }
                }
                _ => {
                    // Stream's private transitions leave only Receiving here.
                    Poll::Ready(Ok(()))
                }
            }
        }

        fn check_deadline(
            &mut self,
            alarm: &mut Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
            waiter: Pin<&wait::Waiter<'_, 'd>>,
            cx: &mut fiber::Context<'_, 'd>,
        ) -> Result<bool, Error<'d, ID>> {
            let mut cause = match alarm {
                Ok(Some(timer)) => {
                    if self
                        .budget
                        .poll_expired(timer, self.port.deadline, cx)
                        .is_pending()
                    {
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
                    unsafe { ptr::drop_in_place(&mut *(*self.value.active).encoded) };
                    self.phase = Phase::Empty;
                }
                Phase::Receiving => {
                    // SAFETY: phase selects this initialized field; no Slot loan survives.
                    let receiving = unsafe { &mut *(*self.value.active).receiving };
                    let connection = receiving.0;
                    // SAFETY: this phase owns the one non-Copy registration.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    let reconnect = if COPY {
                        registration.retire();
                        true
                    } else {
                        registration.retire_order(cx.region_token()) == reply::order::State::Linked
                    };
                    self.phase = Phase::Empty;
                    if reconnect {
                        self.port.shared.reconnect(connection, cause);
                    }
                }
                Phase::Failed => {
                    // SAFETY: constructor error precedes later admission failures.
                    cause = unsafe { self.value.failed };
                    self.phase = Phase::Empty;
                }
                _ => {}
            }
            *alarm = Ok(None);
            Err(cause.into())
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I,
        D,
        T,
        const ID: u8,
        const COPY: bool,
        const OPEN: bool,
        B: crate::schema::Wire,
    > Drop for Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn drop(&mut self) {
            // The Stream owns this same request; COPY alone requires reconnect on cancellation.
            unsafe {
                super::super::raw::cancel::<
                    I,
                    D,
                    B,
                    PhantomData<fn() -> Mode<COPY, OPEN>>,
                    conn::Id<'d, KeyTag<ID>>,
                    COPY,
                    ID,
                    0,
                >(self.phase, &mut self.value, self.port);
            };
        }
    }

    impl<
        'borrow,
        'app,
        'port: 'app + 'borrow,
        'd: 'port,
        I,
        D,
        T,
        const ID: u8,
        const OPEN: bool,
        B: crate::schema::Wire,
    > fiber::Fiber<'d>
        for Operation<
            'borrow,
            'd,
            &'borrow mut Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>,
        >
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
        T: From<replies::Payload<'port, 'd>>,
    {
        type Output = Result<Option<T>, Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            if !this.stream.check_deadline(this.deadline, waiter, cx)? {
                return Poll::Ready(Ok(None));
            }
            match ready!(this.stream.receive(cx, waiter)) {
                Ok(()) => {}
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let phase = &mut this.stream.phase;
            let value = &mut this.stream.value;
            let receiving = unsafe { &mut *value.active.receiving };
            let wake = cx.completion();
            let result = match ready!(
                receiving
                    .3
                    .poll_stream::<Error<'d, ID>>(cx.region_token(), Some(wake),)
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

    impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> traits::Sink<'d, ID>
        for Stream<'app, 'port, 'd, I, D, (), ID, true, false>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        fn write<'a>(
            &'a mut self,
            chunk: &'a [u8],
        ) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'a {
            Operation::new(self.try_alarm::<false>(), self, chunk)
        }

        fn cancel(mut self) {
            match self.phase {
                Phase::Encoded => {
                    // SAFETY: this phase owns the initialized encoded frame.
                    unsafe { ptr::drop_in_place(&mut *(*self.value.active).encoded) };
                    self.phase = Phase::Empty;
                }
                Phase::Receiving => {
                    // SAFETY: the active field owns the connection identity and registration.
                    let receiving = unsafe { &mut *(*self.value.active).receiving };
                    let connection = receiving.0;
                    // SAFETY: cancellation consumes this registration once.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    self.phase = Phase::Empty;
                    self.port.shared.reconnect(connection, crate::Error::Closed);
                }
                _ => {}
            }
        }

        fn finish(self) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
            Operation::new(self.try_alarm::<false>(), self, Finishing::Opening)
        }
    }

    impl<'borrow, 'app, 'port: 'app + 'borrow, 'd: 'port, I, D, const ID: u8> fiber::Fiber<'d>
        for Operation<
            'borrow,
            'd,
            &'borrow mut Stream<'app, 'port, 'd, I, D, (), ID, true, false>,
            &'borrow [u8],
        >
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            this.stream.check_deadline(this.deadline, waiter, cx)?;
            match ready!(this.stream.receive(cx, waiter)) {
                Ok(()) => {}
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let port = this.stream.port;
            let phase = &mut this.stream.phase;
            let value = &mut this.stream.value;
            let receiving = unsafe { &mut *value.active.receiving };
            let result = 'write: {
                if let Poll::Ready(outcome) = receiving.3.poll_unit(cx.region_token(), None) {
                    let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                    let connection = receiving.0;
                    // SAFETY: terminal observation completed; no Slot loan survives.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    *phase = Phase::Empty;
                    port.shared.reconnect(connection, crate::Error::Closed);
                    break 'write match outcome {
                        Err(error) => Err(error),
                        Ok(()) => Err(crate::Error::Closed.into()),
                    };
                }
                if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                    break 'write Err(error);
                }
                let mut span = match requests::try_acquire(&port.requests) {
                    Ok(span) => span,
                    Err(error) => break 'write Err(error.into()),
                };
                let mut writer = encode::Writer(span.spare());
                let encoded = writer.copy_data(this.action);
                write::Commit::commit(writer.0);
                if let Err(error) = encoded {
                    break 'write Err(crate::Error::from(error).into());
                }
                let mut storage = MaybeUninit::uninit();
                let frame = match NonEmpty::try_new(span) {
                    Ok(frame) => o3::mem::slot::raw::Vacant::new(&mut storage).insert(frame),
                    Err(rejected) => {
                        break 'write Err(crate::Error::RequestLoad(rejected.discard()).into());
                    }
                };
                break 'write port
                    .try_enqueue(receiving.0, frame, cx.region_token())
                    .map_err(Error::from);
            };
            *this.deadline = Ok(None);
            Poll::Ready(result)
        }
    }

    impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> fiber::Fiber<'d>
        for Operation<'app, 'd, Stream<'app, 'port, 'd, I, D, (), ID, true, false>, Finishing>
    where
        I: Instance<Queries: 'd> + 'd,
        D: crate::api::Route<'d, ID>,
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, cx) = call.into_parts();
            let this = this.project();
            let waiter = this.waiter.as_ref();
            this.stream.check_deadline(this.deadline, waiter, cx)?;
            match ready!(this.stream.receive(cx, waiter)) {
                Ok(()) => {}
                Err(error) => {
                    *this.deadline = Ok(None);
                    return Poll::Ready(Err(error));
                }
            };
            let port = this.stream.port;
            let phase = &mut this.stream.phase;
            let value = &mut this.stream.value;
            let receiving = unsafe { &mut *value.active.receiving };
            let result = 'finish: {
                let wake = cx.completion();
                if let Poll::Ready(outcome) = receiving.3.poll_unit(cx.region_token(), Some(wake)) {
                    let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                    let connection = receiving.0;
                    // SAFETY: terminal observation completed; no Slot loan survives.
                    let registration = unsafe { ptr::read(&receiving.3) };
                    registration.retire();
                    *phase = Phase::Empty;
                    if matches!(*this.action, Finishing::Opening) {
                        port.shared.reconnect(connection, crate::Error::Closed);
                    }
                    break 'finish outcome;
                }
                if matches!(*this.action, Finishing::Opening) {
                    if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                        break 'finish Err(error);
                    }
                    if let Err(error) = port.try_sync(receiving.0, cx.region_token()) {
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
