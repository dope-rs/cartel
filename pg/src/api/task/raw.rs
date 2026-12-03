use crate::api::results::{GroupFailure, Row, group::Outcome};
use crate::api::{self, request, results, task::lease};
use crate::port::replies::groups;
use crate::port::{self, Instance, replies};
use crate::reply::{Error, group::Ledger};
use crate::schema::{self, groups::List};
use cartel_core::{
    deadline,
    reply::{order, recv, usage},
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
use o3::buffer::pool::Span;
use o3::depot::{
    arena::pool::{self, shared},
    array::init,
};
use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Phase {
    Empty,
    Encoded,
    Receiving,
    Failed,
}

pub(crate) union Values<F, R> {
    pub(crate) active: ManuallyDrop<port::raw::Transfer<F, R>>,
    pub(crate) failed: crate::Error,
}

#[pin_project::pin_project(PinnedDrop)]
pub(in crate::api) struct Operation<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D,
    B,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> {
    pub(in crate::api) port: &'port port::Port<'d, I, ID>,
    pub(in crate::api) phase: Phase,
    pub(in crate::api) value:
        Values<(D, NonEmpty<B>, M), port::raw::Receiving<'port, 'd, G, M::Observer, N>>,
    pub(in crate::api) alarm: MaybeUninit<timer::Alarm<'d>>,
    marker: PhantomData<fn() -> K>,
    #[pin]
    pub(in crate::api) waiter: wait::Waiter<'app, 'd>,
}

type Single<
    'app,
    'port,
    'd,
    I,
    D,
    X,
    const RECOVER: bool,
    const ID: u8,
    B = Span,
    G = conn::Id<'d, KeyTag<ID>>,
> = Operation<'app, 'port, 'd, I, D, B, PhantomData<fn() -> X>, G, RECOVER, ID, 0, ()>;

type State<'d> = region::Value<region::Identity<'d, 1>, groups::Collector>;

type Group<'app, 'port, 'd, I, T, D, const ID: u8, const N: usize> = Operation<
    'app,
    'port,
    'd,
    I,
    D,
    Span,
    pool::raw::Unique<'port, shared::Resident<State<'d>>, (), shared::Initialized>,
    conn::Id<'d, KeyTag<ID>>,
    false,
    ID,
    N,
    T,
>;

type Command<'port, 'd, T> = Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>>;

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D,
    B,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    fn failed(port: &'port port::Port<'d, I, ID>, error: crate::Error) -> Self {
        Self {
            port,
            phase: Phase::Failed,
            value: Values { failed: error },
            alarm: MaybeUninit::uninit(),
            marker: PhantomData,
            waiter: wait::Waiter::new(),
        }
    }

    fn encoded(
        port: &'port port::Port<'d, I, ID>,
        target: D,
        frame: NonEmpty<B>,
        mode: M,
        clock: impl deadline::Start<'d>,
    ) -> Self {
        match clock.reserve() {
            Ok(alarm) => Self {
                port,
                phase: Phase::Encoded,
                value: Values {
                    active: ManuallyDrop::new(port::raw::Transfer {
                        encoded: ManuallyDrop::new((target, frame, mode)),
                    }),
                },
                alarm: MaybeUninit::new(alarm),
                marker: PhantomData,
                waiter: wait::Waiter::new(),
            },
            Err(error) => {
                drop(frame);
                drop(mode);
                Self::failed(port, crate::Error::Deadline(error))
            }
        }
    }
}

pub(in crate::api) fn typed<
    'p,
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    Q: schema::TypedQuery,
    GroupPath,
    ItemPath,
    F: api::Frame,
    X: api::Sync,
    const ID: u8,
>(
    port: &'port port::Port<'d, I, ID>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    target: D,
    params: Q::Params<'p>,
    frame: F,
    clock: impl deadline::Start<'d>,
) -> Single<'app, 'port, 'd, I, D, X, false, ID, F::Body<'d, Q>>
where
    <I::Queries as schema::QuerySet>::Groups: List<(Q, GroupPath, ItemPath)>,
{
    match api::Frame::typed::<Q, _, true>(frame, &port.requests.frames, params) {
        Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock),
        Err(error) => Operation::failed(port, error),
    }
}

pub(in crate::api) fn request<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    X: api::Sync,
    const RECOVER: bool,
    const ID: u8,
>(
    port: &'port port::Port<'d, I, ID>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    target: D,
    stmt: request::Request<'_>,
    frame: impl api::Frame,
    clock: impl deadline::Start<'d>,
) -> Single<'app, 'port, 'd, I, D, X, RECOVER, ID> {
    match stmt.encode(&port.requests.frames, frame) {
        Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock),
        Err(error) => Operation::failed(port, error),
    }
}

pub(in crate::api) fn begin<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    const ID: u8,
>(
    port: &'port port::Port<'d, I, ID>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    stmt: request::Request<'_>,
) -> Single<
    'app,
    'port,
    'd,
    I,
    api::Pooled,
    api::ExtractUnit<ID>,
    true,
    ID,
    Span,
    port::Transaction<'d, ID>,
> {
    match stmt.encode(&port.requests.frames, ()) {
        Ok(frame) => Operation::encoded(port, api::Pooled, frame, PhantomData, port.deadline),
        Err(error) => Operation::failed(port, error),
    }
}

pub(in crate::api) fn group<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    Q: schema::TypedQuery,
    GroupPath,
    ItemPath,
    const ID: u8,
    const N: usize,
>(
    port: &'port port::Port<'d, I, ID>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    target: D,
    params: [Q::Params<'_>; N],
    frame: impl api::Frame,
    clock: impl deadline::Start<'d>,
) -> Group<'app, 'port, 'd, I, Q::Row, D, ID, N>
where
    <I::Queries as schema::QuerySet>::Groups: List<(Q, GroupPath, ItemPath)>,
{
    const { assert!(N > 0 && N < u32::MAX as usize) };
    match request::group::<Q, I, GroupPath, ItemPath, ID, N>(port, params, frame) {
        Ok((frame, mode)) => Operation::encoded(port, target, frame, mode, clock),
        Err(error) => Operation::failed(port, error),
    }
}

/// # Safety
/// The phase selects the sole live field, with no surviving field loan.
pub(in crate::api) unsafe fn cancel<
    'port,
    'd,
    I,
    D,
    B,
    M,
    G,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
>(
    phase: Phase,
    value: &mut Values<(D, NonEmpty<B>, M), port::raw::Receiving<'port, 'd, G, M::Observer, N>>,
    port: &port::Port<'d, I, ID>,
) where
    I: Instance<Queries: 'd> + 'd,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
{
    match phase {
        Phase::Encoded => {
            unsafe { ManuallyDrop::drop(&mut value.active.encoded) };
        }
        Phase::Receiving => {
            let received = unsafe { &mut *value.active.receiving };
            if RECOVER {
                received.target.abort(port, crate::Error::Closed);
            }
            let lane = received.terminal.lane();
            for owner in unsafe { ptr::read(&received.observer) } {
                groups::Collector::release(owner, lane);
            }
            for command in &mut received.commands {
                unsafe { ptr::read(command) }.retire();
            }
            unsafe { ptr::read(&received.terminal) }.retire();
        }
        Phase::Empty | Phase::Failed => {}
    }
}

#[pin_project::pinned_drop]
impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D,
    B,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> PinnedDrop for Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        let phase = mem::replace(this.phase, Phase::Empty);
        if matches!(phase, Phase::Encoded | Phase::Receiving) {
            unsafe {
                cancel::<I, D, B, M, G, RECOVER, ID, N>(phase, this.value, *this.port);
                this.alarm.assume_init_drop();
            }
        }
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    B: api::Wire<'d>,
    M: port::raw::Mode<'port, 'd, 0>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    K,
> Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, 0, K>
{
    unsafe fn receive(
        self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), Error<'d, ID>>>
    where
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let this = self.project();
        let port = *this.port;
        let phase = this.phase;
        let value = this.value;
        let alarm = this.alarm;
        let waiter = this.waiter.as_ref();
        if let Phase::Failed = *phase {
            let error = unsafe { value.failed };
            *phase = Phase::Empty;
            return Poll::Ready(Err(error.into()));
        }
        let (window, point) = match *phase {
            Phase::Encoded => (
                Some(&port.deadline.window),
                deadline::RequestPhase::Admission,
            ),
            _ => (None, deadline::RequestPhase::Response),
        };
        if deadline::poll(unsafe { alarm.assume_init_ref() }, window, cx).is_ready() {
            let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
            waiter.unregister();
            let previous = mem::replace(phase, Phase::Empty);
            match previous {
                Phase::Encoded => unsafe {
                    cancel::<I, D, B, M, G, RECOVER, ID, 0>(previous, value, port);
                    alarm.assume_init_drop();
                },
                _ => {
                    let received = unsafe { &mut *value.active.receiving };
                    let target = received.target;
                    for owner in unsafe { ptr::read(&received.observer) } {
                        groups::Collector::release(owner, received.terminal.lane());
                    }
                    let entry = unsafe { ptr::read(&received.terminal) };
                    let restart = if RECOVER {
                        entry.retire();
                        true
                    } else {
                        entry.retire_order(cx.region_token()) == order::State::Linked
                    };
                    unsafe { alarm.assume_init_drop() };
                    if restart {
                        target.abort(port, cause);
                    }
                }
            }
            return Poll::Ready(Err(cause.into()));
        }
        if let Phase::Receiving = *phase {
            return Poll::Ready(Ok(()));
        }
        match ready!(unsafe {
            port::raw::register::<I, D, B, M, G, ID, 0>(port, &mut *value.active, cx, waiter)
        }) {
            Ok(()) => {
                *phase = Phase::Receiving;
                waiter.unregister();
                Poll::Ready(Ok(()))
            }
            Err(error) => {
                *phase = Phase::Empty;
                unsafe {
                    cancel::<I, D, B, M, G, RECOVER, ID, 0>(Phase::Encoded, value, port);
                    alarm.assume_init_drop();
                }
                Poll::Ready(Err(error))
            }
        }
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    T: schema::Row,
    B: api::Wire<'d>,
    const ID: u8,
> Fiber<'d> for Single<'app, 'port, 'd, I, D, api::ExtractAll<T, ID>, false, ID, B>
{
    type Output = Result<results::Collection<'port, 'd, T>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(unsafe { this.as_mut().receive(cx) })?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result = ready!(unsafe { active.terminal.poll_all(cx.region_token(), Some(wake)) });
        let result = match result {
            Ok(batch) => Ok(results::Collection::new(batch)),
            Err(cause) => Err(cause.into()),
        };
        *this.phase = Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    T: results::First<'port, 'd>,
    B: api::Wire<'d>,
    const ID: u8,
> Fiber<'d>
    for Single<'app, 'port, 'd, I, D, api::ExtractFirst<Result<T, Error<'d, ID>>>, false, ID, B>
{
    type Output = Result<T, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(unsafe { this.as_mut().receive(cx) })?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result = match ready!(
            active
                .terminal
                .poll_first::<Error<'d, ID>>(cx.region_token(), Some(wake),)
        ) {
            Ok(node) => T::from_first(node.map(replies::Payload::from_node)).map_err(Into::into),
            Err(error) => Err(error),
        };
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    const REQUIRED: bool,
> Fiber<'d> for Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID, REQUIRED>, false, ID, B>
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(unsafe { this.as_mut().receive(cx) })?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result =
            ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    D: port::Route<'d, ID>,
    G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    const ID: u8,
> Fiber<'d> for Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID>, true, ID, Span, G>
{
    type Output = Result<G, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(unsafe { this.as_mut().receive(cx) })?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result: Result<(), Error<'d, ID>> =
            ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
        let port = *this.port;
        let target = active.target;
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(match result {
            Ok(()) => Ok(target),
            Err(error) => {
                if G::BEGIN {
                    target.abort(port, crate::Error::Closed);
                }
                Err(error)
            }
        })
    }
}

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
    I: Instance<Queries: 'd> + 'd,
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

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, D: Copy, const ID: u8>
    Acquire<'app, 'port, 'd, I, D, ID>
{
    pub(in crate::api) fn new(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
    ) -> Self {
        match port.deadline.into_parts().0.try_alarm() {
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

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, D: Copy, const ID: u8> Fiber<'d>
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
                let Some(alarm) = alarm.pending_after(port.deadline.window.borrow(), now, wake)
                else {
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

fn take<'port, 'd, T>(
    command: recv::Registration<
        'port,
        'd,
        replies::Row<'d>,
        usage::Counted,
        replies::ReplyFailure<'d>,
        replies::Tag<'d>,
    >,
    token: &mut region::Token<region::Identity<'d>>,
) -> Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>> {
    let outcome =
        match command.poll_first::<Outcome<Infallible, replies::ReplyFailure<'d>>>(token, None) {
            Poll::Pending => Outcome::Unobserved,
            Poll::Ready(Ok(Some(node))) => {
                Outcome::Completed(Row::from(replies::Payload::from_node(node)))
            }
            Poll::Ready(Ok(None)) => {
                Outcome::Failed(replies::ReplyFailure::Failed(crate::Error::NotFound))
            }
            Poll::Ready(Err(error)) => match error {
                Outcome::Completed(never) => match never {},
                Outcome::Failed(error) => Outcome::Failed(error),
                Outcome::Interrupted(error) => Outcome::Interrupted(error),
                Outcome::Server => Outcome::Server,
                Outcome::Skipped => Outcome::Skipped,
                Outcome::Unobserved => Outcome::Unobserved,
            },
        };
    command.retire();
    outcome
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd> + 'd,
    T,
    const ID: u8,
    const N: usize,
    D: port::Route<'d, ID>,
> Fiber<'d> for Group<'app, 'port, 'd, I, T, D, ID, N>
{
    type Output = Result<[Row<'port, 'd, T>; N], GroupFailure<'port, 'd, T, N, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let active: &mut port::raw::Receiving<
            'port,
            'd,
            conn::Id<'d, KeyTag<ID>>,
            [pool::raw::Shared<'port, State<'d>>; 1],
            N,
        >;
        let lane;
        let mut sync = None;
        let cause = 'response: {
            'admitted: {
                let error = match *this.phase {
                    Phase::Failed => {
                        // SAFETY: the matched constructor-error phase contains only this Copy error.
                        let error = unsafe { this.value.failed };
                        *this.phase = Phase::Empty;
                        Error::from(error)
                    }
                    Phase::Encoded => {
                        let error = 'encoded: {
                            // SAFETY: Encoded owns its initialized alarm.
                            if deadline::poll(
                                unsafe { this.alarm.assume_init_ref() },
                                Some(&port.deadline.window),
                                cx,
                            )
                            .is_ready()
                            {
                                waiter.unregister();
                                *this.phase = Phase::Empty;
                                unsafe { ManuallyDrop::drop(&mut this.value.active.encoded) };
                                break 'encoded crate::Error::RequestTimeout(
                                    deadline::Elapsed::new(deadline::RequestPhase::Admission),
                                )
                                .into();
                            }
                            match ready!(unsafe {
                                port::raw::register::<I, D, Span, _, conn::Id<'d, KeyTag<ID>>, ID, N>(
                                    port,
                                    &mut *this.value.active,
                                    cx,
                                    waiter,
                                )
                            }) {
                                Ok(()) => {
                                    *this.phase = Phase::Receiving;
                                    waiter.unregister();
                                    active = unsafe { &mut *this.value.active.receiving };
                                    break 'admitted;
                                }
                                Err(error) => {
                                    *this.phase = Phase::Empty;
                                    unsafe { ManuallyDrop::drop(&mut this.value.active.encoded) };
                                    error
                                }
                            }
                        };
                        unsafe { this.alarm.assume_init_drop() };
                        error
                    }
                    _ => {
                        // SAFETY: Group's private transitions and affine polling leave only Receiving.
                        active = unsafe { &mut *this.value.active.receiving };
                        if deadline::poll(unsafe { this.alarm.assume_init_ref() }, None, cx)
                            .is_ready()
                        {
                            lane = active.terminal.lane();
                            break 'response Some(crate::Error::RequestTimeout(
                                deadline::Elapsed::new(deadline::RequestPhase::Response),
                            ));
                        }
                        break 'admitted;
                    }
                };
                return Poll::Ready(Err(GroupFailure {
                    outcomes: [const { Outcome::Unobserved }; N],
                    diagnostics: Ledger::empty(),
                    sync: None,
                    cause: Some(error),
                }));
            }
            lane = active.terminal.lane();
            let wake = cx.completion();
            let result = ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),));
            sync = Some(result.map_err(Error::from));
            // SAFETY: Ready consumes this exact entry; no later await can repeat it.
            unsafe { ptr::read(&active.terminal) }.retire();
            None
        };
        let port::raw::Receiving {
            target: id,
            observer,
            commands,
            terminal,
        } = active;
        let [observer] = observer;
        let (token, state) = cx.driver().regions_mut();
        if sync.is_none()
            && let Poll::Ready(result) = terminal.poll_unit(token, None)
        {
            sync = Some(result.map_err(Error::from));
            // SAFETY: only the unobserved Sync remains live here.
            unsafe { ptr::read(terminal) }.retire();
        }
        let mut storage = MaybeUninit::uninit();
        let mut failures = MaybeUninit::<[Command<'port, 'd, T>; N]>::uninit();
        let mut rows = init::Guard::<_, N>::new(&mut storage);
        let rows_out = loop {
            let vacant = match rows.next() {
                ControlFlow::Break(full) => break Ok(full),
                ControlFlow::Continue(vacant) => vacant,
            };
            // SAFETY: this vacancy selects the next unconsumed command in the same N array.
            match take(unsafe { ptr::read(vacant.get_mut(commands)) }, token) {
                Outcome::Completed(row) => rows = vacant.insert(row),
                outcome => {
                    let filled = vacant.as_slice().len() + 1;
                    // SAFETY: the array layouts agree; the two loops fill exactly the remaining slots.
                    let outputs: &mut [MaybeUninit<Command<'port, 'd, T>>; N] =
                        unsafe { &mut *failures.as_mut_ptr().cast() };
                    vacant.get_mut(outputs).write(outcome);
                    for (row, output) in vacant.into_iter().zip(outputs.iter_mut()) {
                        output.write(Outcome::Completed(row));
                    }
                    for (command, output) in
                        commands.iter_mut().zip(outputs.iter_mut()).skip(filled)
                    {
                        // SAFETY: the failed prefix consumed only the preceding commands.
                        output.write(take(unsafe { ptr::read(command) }, token));
                    }
                    break Err(());
                }
            }
        };
        waiter.unregister();
        let notes = groups::Collector::snapshot(state, observer, lane);
        if sync.is_none() {
            // SAFETY: a pending Sync was not consumed by either observation above.
            unsafe { ptr::read(terminal) }.retire();
        }
        let id = *id;
        // SAFETY: command and Sync ownership is discharged; this is the sole observer edge.
        let observer = unsafe { ptr::read(observer) };
        *this.phase = Phase::Empty;
        let cause = match cause {
            Some(error) => {
                // SAFETY: timeout retains the initialized alarm until this original release point.
                unsafe { this.alarm.assume_init_drop() };
                groups::Collector::release(observer, lane);
                port.shared.reconnect(id, error);
                Some(Error::from(error))
            }
            None => {
                groups::Collector::release(observer, lane);
                // SAFETY: ordinary completion drops the alarm after its observer.
                unsafe { this.alarm.assume_init_drop() };
                None
            }
        };
        match rows_out {
            Ok(rows) if matches!(sync, Some(Ok(()))) && cause.is_none() && notes.is_empty() => {
                return Poll::Ready(Ok(rows.into_array()));
            }
            Ok(rows) => {
                // SAFETY: the full guard and destination array have the same N positions.
                let outputs: &mut [MaybeUninit<Command<'port, 'd, T>>; N] =
                    unsafe { &mut *failures.as_mut_ptr().cast() };
                for (row, output) in rows.into_iter().zip(outputs.iter_mut()) {
                    output.write(Outcome::Completed(row));
                }
            }
            Err(()) => {}
        }
        Poll::Ready(Err(GroupFailure {
            // SAFETY: either the complete rows or the failed-prefix path initialized every position.
            outcomes: unsafe { failures.assume_init() },
            diagnostics: notes,
            sync,
            cause,
        }))
    }
}
