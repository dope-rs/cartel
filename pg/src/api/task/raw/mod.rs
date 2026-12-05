use crate::port::{ready::targets::Route, replies::groups::Collector};
mod acquire;
mod ending;
mod fiber;
mod storage;
pub(in crate::api::task) use storage::{Active, Storage};
use crate::{
    api::{self, results::group::Failure, task::lease},
    port::{self, Instance},
};
pub(in crate::api) use acquire::Acquire;
pub(in crate::api) use ending::Ending;
use cartel_core::{deadline, reply::order};
use dope::{
    core::{
        driver::schedule::clock::timer,
        executor::task::{context::Context, wait},
    },
    manifold::network::conn::egress::NonEmpty,
};
use std::{
    marker::PhantomData,
    mem::{self, ManuallyDrop, MaybeUninit},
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
    I: Instance,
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
    output: K,
    #[pin]
    pub(in crate::api) waiter: wait::Waiter<'app, 'd>,
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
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
    fn failed(port: &'port port::Port<'d, I, ID>, error: crate::Error, output: K) -> Self {
        Self {
            port,
            phase: Phase::Failed,
            value: Values { failed: error },
            alarm: MaybeUninit::uninit(),
            output,
            waiter: wait::Waiter::new(),
        }
    }

    fn encoded(
        port: &'port port::Port<'d, I, ID>,
        target: D,
        frame: NonEmpty<B>,
        mode: M,
        clock: impl deadline::Start<'d>,
        output: K,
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
                output,
                waiter: wait::Waiter::new(),
            },
            Err(error) => {
                drop(frame);
                drop(mode);
                Self::failed(port, crate::Error::Deadline(error), output)
            }
        }
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    fn admit(
        self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Option<deadline::Elapsed>, crate::reply::Error<'d, ID>>>
    where
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let this = self.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        match *this.phase {
            Phase::Receiving => {
                let expired = port
                    .deadline
                    .poll(unsafe { this.alarm.assume_init_ref() }, cx);
                return Poll::Ready(Ok(expired
                    .is_ready()
                    .then_some(deadline::Elapsed::new(deadline::RequestPhase::Response))));
            }
            Phase::Failed => {
                *this.phase = Phase::Empty;
                return Poll::Ready(Err(unsafe { this.value.failed }.into()));
            }
            Phase::Empty => unreachable!("phase"),
            Phase::Encoded => {}
        }
        let alarm = unsafe { this.alarm.assume_init_ref() };
        let error = if port.deadline.poll(alarm, cx).is_ready() {
            waiter.unregister();
            crate::Error::RequestTimeout(deadline::Elapsed::new(deadline::RequestPhase::Admission))
                .into()
        } else {
            match ready!(unsafe {
                port::raw::register::<I, D, B, M, G, ID, N>(
                    port,
                    &mut *this.value.active,
                    cx,
                    waiter,
                )
            }) {
                Ok(()) => {
                    *this.phase = Phase::Receiving;
                    waiter.unregister();
                    return Poll::Ready(Ok(None));
                }
                Err(error) => error,
            }
        };
        *this.phase = Phase::Empty;
        unsafe {
            ManuallyDrop::drop(&mut this.value.active.encoded);
            this.alarm.assume_init_drop();
        }
        Poll::Ready(Err(error))
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    M: port::raw::Mode<'port, 'd, 0>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    K,
> Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, 0, K>
{
    fn receive(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), crate::reply::Error<'d, ID>>>
    where
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let Some(elapsed) = ready!(self.as_mut().admit(cx))? else {
            return Poll::Ready(Ok(()));
        };
        let this = self.project();
        this.waiter.as_ref().unregister();
        *this.phase = Phase::Empty;
        let received = unsafe { &mut *this.value.active.receiving };
        let target = received.target;
        for owner in unsafe { ptr::read(&received.observer) } {
            Collector::release(owner, received.terminal.lane());
        }
        let entry = unsafe { ptr::read(&received.terminal) };
        let restart = if RECOVER {
            entry.retire();
            true
        } else {
            entry.retire_order(cx.region_token()) == order::State::Linked
        };
        unsafe { this.alarm.assume_init_drop() };
        let cause = crate::Error::RequestTimeout(elapsed);
        if restart {
            target.abort(*this.port, cause);
        }
        Poll::Ready(Err(cause.into()))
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
    I: Instance,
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
                Collector::release(owner, lane);
            }
            let (terminal, commands) = unsafe { port::raw::split(&mut received.terminal) };
            for command in commands {
                command.retire();
            }
            terminal.retire();
        }
        Phase::Empty | Phase::Failed => {}
    }
}

#[pin_project::pinned_drop]
impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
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

use crate::{
    api::request,
    port::ready::targets::Transaction,
    schema::{self, groups::List},
};
use dope::{
    core::{client::Bound, driver::route::KeyTag},
    manifold::client::conn,
};
use o3::{
    base::cell::region,
    buffer::pool::Span,
    depot::arena::pool::{self, shared},
};

type State<'d> = region::Value<region::Identity<'d, 1>, Collector>;

type Group<'out, 'app, 'port, 'd, I, T, D, const ID: u8, const N: usize> = Operation<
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
    MaybeUninit<&'out mut MaybeUninit<Failure<'port, 'd, T, N, ID>>>,
>;

pub(in crate::api) fn group<
    'out,
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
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
    output: &'out mut MaybeUninit<Failure<'port, 'd, Q::Row, N, ID>>,
    frame: impl api::Frame,
    clock: impl deadline::Start<'d>,
) -> Group<'out, 'app, 'port, 'd, I, Q::Row, D, ID, N>
where
    <I::Queries as schema::QuerySet>::Groups: List<(Q, GroupPath, ItemPath)>,
{
    const { assert!(N > 0 && N < u32::MAX as usize) };
    let output = MaybeUninit::new(output);
    match request::group::<Q, I, GroupPath, ItemPath, ID, N>(port, params, frame) {
        Ok((frame, mode)) => Operation::encoded(port, target, frame, mode, clock, output),
        Err(error) => Operation::failed(port, error, output),
    }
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

pub(in crate::api) fn typed<
    'p,
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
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
        Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock, ()),
        Err(error) => Operation::failed(port, error, ()),
    }
}

pub(in crate::api) fn request<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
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
        Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock, ()),
        Err(error) => Operation::failed(port, error, ()),
    }
}

pub(in crate::api) fn begin<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance<Queries: 'd>,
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
    Transaction<'d, ID>,
> {
    match stmt.encode(&port.requests.frames, ()) {
        Ok(frame) => Operation::encoded(port, api::Pooled, frame, PhantomData, port.deadline, ()),
        Err(error) => Operation::failed(port, error, ()),
    }
}
