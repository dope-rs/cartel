use crate::api::{
    self, request,
    traits::{self, Sealed},
};
use crate::port::replies::groups::Collector;
use crate::port::{self, Instance, replies, requests};
use crate::protocol::encode;
use crate::reply::Error;
use crate::schema::{self, groups};
use cartel_core::{
    deadline,
    reply::{order, recv::Accepted},
};
use dope::core::client::Bound;
use dope::core::driver::{route::KeyTag, schedule::clock::timer};
use dope::core::executor::task::{
    Fiber,
    context::{Context, PollCall},
    wait,
};
use dope::manifold::{client::conn, network::conn::egress::NonEmpty};
use o3::base::cell::region;
use o3::buffer::{
    pool::Span,
    write::{self, SpareExt as _},
};
use o3::depot::arena::pool;
use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

mod dispatch;
pub(crate) mod lease;
pub(crate) mod raw;

pub(crate) use dispatch::Due;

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

pub(in crate::api) struct Stream<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B: api::Wire<'d> = Span,
> {
    port: &'port port::Port<'d, I, ID>,
    phase: raw::Phase,
    value: raw::Values<
        (D, NonEmpty<B>, PhantomData<fn() -> Mode<COPY, OPEN>>),
        port::raw::Receiving<
            'port,
            'd,
            conn::Id<'d, KeyTag<ID>>,
            [pool::raw::Shared<'port, region::Value<region::Identity<'d, 1>, Collector>>; 0],
            0,
        >,
    >,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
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
    B: api::Wire<'d>,
> Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    fn try_alarm<const EOF: bool>(&self) -> Result<Option<timer::Alarm<'d>>, timer::Exhausted> {
        match self.phase {
            raw::Phase::Failed => Ok(None),
            raw::Phase::Empty if EOF => Ok(None),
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
    B: api::Wire<'d>,
> Sealed for Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
}

impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const OPEN: bool, B: api::Wire<'d>>
    traits::Stream<'d, ID> for Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Item = T;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<T>, Error<'d, ID>>> + '_ {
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

impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const COPY: bool, const OPEN: bool>
    Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    pub(in crate::api) fn new(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        stmt: request::Request<'_>,
        frame: impl api::Frame,
        clock: impl Into<Due<'d>>,
    ) -> Self {
        let encoded = stmt.encode(&port.requests.frames, frame);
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
    B: api::Wire<'d>,
> Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    fn encoded(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        result: Result<NonEmpty<B>, crate::Error>,
        clock: impl Into<Due<'d>>,
    ) -> Self {
        let budget = clock.into();
        match result {
            Ok(frame) => Self {
                port,
                phase: raw::Phase::Encoded,
                value: raw::Values {
                    active: ManuallyDrop::new(port::raw::Transfer {
                        encoded: ManuallyDrop::new((target, frame, PhantomData)),
                    }),
                },
                _bound: bound,
                budget,
                item: PhantomData,
            },
            Err(error) => Self {
                port,
                phase: raw::Phase::Failed,
                value: raw::Values { failed: error },
                _bound: bound,
                budget,
                item: PhantomData,
            },
        }
    }

    pub(in crate::api) fn typed<Q, GroupPath, ItemPath, F>(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        params: Q::Params<'_>,
        frame: F,
        clock: impl Into<Due<'d>>,
    ) -> Self
    where
        Q: schema::TypedQuery,
        F: api::Frame<Body<'d, Q> = B>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let encoded = api::Frame::typed::<Q, _, false>(frame, &port.requests.frames, params);
        Self::encoded(port, bound, target, encoded, clock)
    }

    fn receive<'target>(
        &mut self,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<(), Error<'d, ID>>>
    where
        'port: 'target,
    {
        match self.phase {
            raw::Phase::Failed => {
                let error = unsafe { self.value.failed };
                self.phase = raw::Phase::Empty;
                Poll::Ready(Err(error.into()))
            }
            raw::Phase::Empty => Poll::Ready(Err(crate::Error::Closed.into())),
            raw::Phase::Encoded => {
                match ready!(unsafe {
                    port::raw::register::<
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
                        self.phase = raw::Phase::Receiving;
                        waiter.unregister();
                        Poll::Ready(Ok(()))
                    }
                    Err(error) => {
                        self.phase = raw::Phase::Empty;
                        unsafe { ManuallyDrop::drop(&mut (*self.value.active).encoded) };
                        Poll::Ready(Err(error))
                    }
                }
            }
            _ => Poll::Ready(Ok(())),
        }
    }

    fn check_time(
        &mut self,
        alarm: &mut Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
        waiter: Pin<&wait::Waiter<'_, 'd>>,
        cx: &mut Context<'_, 'd>,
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
                    raw::Phase::Receiving => deadline::RequestPhase::Response,
                    _ => deadline::RequestPhase::Admission,
                };
                crate::Error::RequestTimeout(deadline::Elapsed::new(phase))
            }
            Err(error) => crate::Error::Deadline(*error),
            Ok(None) => {
                if matches!(self.phase, raw::Phase::Failed) {
                    // SAFETY: Failed owns the original Copy constructor error.
                    let error = unsafe { self.value.failed };
                    self.phase = raw::Phase::Empty;
                    return Err(error.into());
                }
                return Ok(false);
            }
        };
        waiter.unregister();
        match self.phase {
            raw::Phase::Encoded => {
                // SAFETY: the selected field owns the original encoded frame.
                unsafe { ptr::drop_in_place(&mut *(*self.value.active).encoded) };
                self.phase = raw::Phase::Empty;
            }
            raw::Phase::Receiving => {
                // SAFETY: phase selects this initialized field; no Slot loan survives.
                let active = unsafe { &mut *(*self.value.active).receiving };
                let conn = active.target;
                // SAFETY: this phase owns the one non-Copy entry.
                let entry = unsafe { ptr::read(&active.terminal) };
                let restart = if COPY {
                    entry.retire();
                    true
                } else {
                    entry.retire_order(cx.region_token()) == order::State::Linked
                };
                self.phase = raw::Phase::Empty;
                if restart {
                    self.port.shared.reconnect(conn, cause);
                }
            }
            raw::Phase::Failed => {
                // SAFETY: constructor error precedes later admission failures.
                cause = unsafe { self.value.failed };
                self.phase = raw::Phase::Empty;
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
    B: api::Wire<'d>,
> Drop for Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    fn drop(&mut self) {
        unsafe {
            raw::cancel::<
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
    B: api::Wire<'d>,
> Fiber<'d>
    for Operation<'borrow, 'd, &'borrow mut Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Output = Result<Option<T>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        if !this.stream.check_time(this.deadline, waiter, cx)? {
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
        let active = unsafe { &mut *value.active.receiving };
        let wake = cx.completion();
        let result = match ready!(
            active
                .terminal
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
        // SAFETY: EOF or error consumes only this active entry; no Slot loan survives.
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *phase = raw::Phase::Empty;
        *this.deadline = Ok(None);
        Poll::Ready(result)
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> traits::Sink<'d, ID>
    for Stream<'app, 'port, 'd, I, D, (), ID, true, false>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    fn write<'a>(
        &'a mut self,
        chunk: &'a [u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'a {
        Operation::new(self.try_alarm::<false>(), self, chunk)
    }

    fn cancel(mut self) {
        match self.phase {
            raw::Phase::Encoded => {
                // SAFETY: this phase owns the initialized encoded frame.
                unsafe { ptr::drop_in_place(&mut *(*self.value.active).encoded) };
                self.phase = raw::Phase::Empty;
            }
            raw::Phase::Receiving => {
                // SAFETY: the active field owns the connection identity and entry.
                let active = unsafe { &mut *(*self.value.active).receiving };
                let conn = active.target;
                // SAFETY: cancellation consumes this entry once.
                let entry = unsafe { ptr::read(&active.terminal) };
                entry.retire();
                self.phase = raw::Phase::Empty;
                self.port.shared.reconnect(conn, crate::Error::Closed);
            }
            _ => {}
        }
    }

    fn finish(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        Operation::new(self.try_alarm::<false>(), self, Finishing::Opening)
    }
}

impl<'borrow, 'app, 'port: 'app + 'borrow, 'd: 'port, I, D, const ID: u8> Fiber<'d>
    for Operation<
        'borrow,
        'd,
        &'borrow mut Stream<'app, 'port, 'd, I, D, (), ID, true, false>,
        &'borrow [u8],
    >
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        this.stream.check_time(this.deadline, waiter, cx)?;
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
        let active = unsafe { &mut *value.active.receiving };
        let result = 'write: {
            use o3::mem::slot;
            if let Poll::Ready(outcome) = active.terminal.poll_unit(cx.region_token(), None) {
                let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                let conn = active.target;
                // SAFETY: terminal observation completed; no Slot loan survives.
                let entry = unsafe { ptr::read(&active.terminal) };
                entry.retire();
                *phase = raw::Phase::Empty;
                port.shared.reconnect(conn, crate::Error::Closed);
                break 'write match outcome {
                    Err(error) => Err(error),
                    Ok(()) => Err(crate::Error::Closed.into()),
                };
            }
            if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                break 'write Err(error);
            }
            let mut span = match requests::try_acquire(&port.requests.frames) {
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
                Ok(frame) => slot::raw::Vacant::new(&mut storage).insert(frame),
                Err(rejected) => {
                    break 'write Err(crate::Error::RequestLoad(rejected.discard()).into());
                }
            };
            break 'write port
                .requests
                .try_enqueue(&port.shared, active.target, frame, cx.region_token())
                .map_err(Error::from);
        };
        *this.deadline = Ok(None);
        Poll::Ready(result)
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> Fiber<'d>
    for Operation<'app, 'd, Stream<'app, 'port, 'd, I, D, (), ID, true, false>, Finishing>
where
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        this.stream.check_time(this.deadline, waiter, cx)?;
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
        let active = unsafe { &mut *value.active.receiving };
        let result = 'finish: {
            let wake = cx.completion();
            if let Poll::Ready(outcome) = active.terminal.poll_unit(cx.region_token(), Some(wake)) {
                let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                let conn = active.target;
                // SAFETY: terminal observation completed; no Slot loan survives.
                let entry = unsafe { ptr::read(&active.terminal) };
                entry.retire();
                *phase = raw::Phase::Empty;
                if matches!(*this.action, Finishing::Opening) {
                    port.shared.reconnect(conn, crate::Error::Closed);
                }
                break 'finish outcome;
            }
            if matches!(*this.action, Finishing::Opening) {
                if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                    break 'finish Err(error);
                }
                if let Err(error) =
                    port.requests
                        .try_sync(&port.shared, active.target, cx.region_token())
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
