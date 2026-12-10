use crate::port::{
    ready::targets::{Candidate, Route},
    replies::groups,
};
mod acquire;
mod each;
mod fiber;
mod storage;
use crate::{
    api::{self, results::group::Failure, task::lease, traits::Sync},
    port::{self, Instance},
    reply,
};
pub(in crate::api) use acquire::Acquire;
use cartel_core::{deadline, reply::order};
use dope::{
    core::{
        driver::schedule::clock::timer,
        executor::task::{Fiber, context::Context, wait},
    },
    manifold::network::conn::egress::NonEmpty,
};
use std::{
    array::IntoIter,
    borrow::Borrow,
    marker::PhantomData,
    mem::MaybeUninit,
    pin::Pin,
    task::{Poll, ready},
};
pub(in crate::api::task) use storage::{Active, Storage};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Phase {
    Empty,
    Encoded,
    Receiving,
    Failed,
}

#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct Operation<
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
    port: &'port port::Port<'d, I, ID>,
    state: State<'port, 'd, D, B, M, G, N>,
    output: K,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

type State<'port, 'd, D, B, M, G, const N: usize> =
    Storage<port::raw::Transfer<'port, 'd, D, B, M, G, N>, timer::Alarm<'d>>;

impl<
    'port,
    'd,
    I: Instance,
    D,
    B,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    pub(in crate::api) fn failed(
        port: &'port port::Port<'d, I, ID>,
        error: crate::Error,
        output: K,
    ) -> Self {
        Self {
            port,
            state: Storage::failed(error),
            output,
            waiter: wait::Waiter::new(),
        }
    }

    pub(in crate::api) fn encoded(
        port: &'port port::Port<'d, I, ID>,
        target: D,
        frame: B,
        mode: M,
        clock: impl deadline::Start<'d>,
        output: K,
    ) -> Self {
        match clock.reserve() {
            Ok(alarm) => Self {
                port,
                state: Storage::encoded(target, frame, mode, alarm),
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

    fn admit<'s, 'target, const EXPIRED: bool>(
        state: &'s mut State<'port, 'd, D, B, M, G, N>,
        port: &'port port::Port<'d, I, ID>,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<Admitted<'s, 'port, 'd, D, B, M, G, N>, crate::reply::Error<'d, ID>>>
    where
        'port: 'target,
        D: Route<'d, ID>,
        B: api::Wire<'d>,
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let due = |alarm: &timer::Alarm<'d>, cx: &mut Context<'_, 'd>| {
            EXPIRED || port.deadline.poll(alarm, cx).is_ready()
        };
        Poll::Ready(match ready!(state.admit(port, cx, waiter, due)) {
            Ok((active, late)) => {
                let phase = deadline::RequestPhase::Response;
                Ok((active, late.then_some(deadline::Elapsed::new(phase))))
            }
            Err(Some(error)) => Err(error),
            Err(None) => {
                let phase = deadline::RequestPhase::Admission;
                Err(crate::Error::RequestTimeout(deadline::Elapsed::new(phase)).into())
            }
        })
    }
}

type Admitted<'s, 'port, 'd, D, B, M, G, const N: usize> = (
    Active<'s, State<'port, 'd, D, B, M, G, N>>,
    Option<deadline::Elapsed>,
);

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    X: Sync,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    K,
> Single<'_, 'port, 'd, I, D, X, RECOVER, ID, B, K, G>
{
    fn receive<'s, 'target, const EXPIRED: bool>(
        state: &'s mut Marked<'port, 'd, D, B, X, G>,
        port: &'port port::Port<'d, I, ID>,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<Received<'s, 'port, 'd, D, B, X, G>, crate::reply::Error<'d, ID>>>
    where
        'port: 'target,
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let (active, elapsed) = ready!(Self::admit::<EXPIRED>(state, port, cx, waiter))?;
        let Some(elapsed) = elapsed else {
            return Poll::Ready(Ok(active));
        };
        let (target, [], terminal, alarm) = active.take();
        let entry = terminal.into_inner();
        let restart = if RECOVER {
            entry.retire();
            true
        } else {
            entry.retire_order(cx.region_token()) == order::State::Linked
        };
        drop(alarm);
        let cause = crate::Error::RequestTimeout(elapsed);
        if restart {
            target.abort::<false>(port, cause);
        }
        Poll::Ready(Err(cause.into()))
    }
}

type Marked<'port, 'd, D, B, X, G> = State<'port, 'd, D, B, PhantomData<fn() -> X>, G, 0>;

type Received<'s, 'port, 'd, D, B, X, G> =
    Active<'s, State<'port, 'd, D, B, PhantomData<fn() -> X>, G, 0>>;

#[pin_project::pinned_drop]
impl<
    'port,
    'd,
    I: Instance,
    D,
    B,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> PinnedDrop for Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    fn drop(self: Pin<&mut Self>) {
        use cartel_core::reply::raw::Receiver;
        let this = self.project();
        if let Some((target, observer, group, alarm)) = this.state.end() {
            if RECOVER {
                target.abort::<false>(*this.port, crate::Error::Closed);
            }
            for owner in observer {
                // SAFETY: the final pinned owner releases the observer of its own lane.
                unsafe { groups::raw::Collector::release(owner, group.lane()) };
            }
            Receiver::retire_group(group);
            drop(alarm);
        }
    }
}

use crate::{api::request, port::ready::targets::Transaction, schema};
use dope::{
    core::{client::Bound, driver::route::KeyTag},
    manifold::client::conn,
};
use o3::buffer::pool::Span;

type Group<'out, 'app, 'port, 'd, I, T, D, const ID: u8, const N: usize> = Operation<
    'app,
    'port,
    'd,
    I,
    D,
    NonEmpty<Span>,
    groups::raw::Writer<'port, 'd>,
    conn::Id<'d, KeyTag<ID>>,
    false,
    ID,
    N,
    MaybeUninit<&'out mut MaybeUninit<Failure<'port, 'd, T, N, ID>>>,
>;

type Single<
    'app,
    'port,
    'd,
    I,
    D,
    X,
    const RECOVER: bool,
    const ID: u8,
    B = NonEmpty<Span>,
    K = (),
    G = conn::Id<'d, KeyTag<ID>>,
> = Operation<'app, 'port, 'd, I, D, B, PhantomData<fn() -> X>, G, RECOVER, ID, 0, K>;

pub(crate) fn repeat<'a, 'p, 'app, 'port, 'd, I, R, Q, X, O, const ID: u8, const N: usize>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    params: &'a [Q::Params<'p>; N],
) -> impl Fiber<'d, Output = O>
where
    I: Instance<Queries: 'd>,
    R: Route<'d, ID>,
    Q: schema::TypedQuery,
    X: port::raw::Read<'port, 'd, Row = Q::Row, Shape = Q::Result>,
    O: From<IntoIter<Result<X::Output, reply::Error<'d, ID>>, N>>,
{
    let pinned = if R::POOLED && N != 0 {
        client
            .target
            .select(&client.port.shared)
            .ok()
            .flatten()
            .map(|view| client.target.pin(view.ready().connection()))
    } else {
        None
    };
    dope_fiber::fiber!('d => async move {
        let replies = if N == 0 {
            IntoIter::default()
        } else if let Some(target) = pinned {
            let client = api::Client { port: client.port, bound: client.bound, target, input: () };
            each::collect::<_, N>(|i| typed::<I, _, Q, (), X, ID, _>(client, &params[i], ())).await
        } else {
            each::collect::<_, N>(|i| typed::<I, R, Q, (), X, ID, _>(client, &params[i], ())).await
        };
        O::from(replies)
    })
}

pub(crate) fn typed<
    'p,
    'app,
    'port,
    'd,
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    Q: schema::TypedQuery,
    S: api::Input<'d>,
    X: Sync,
    const ID: u8,
    K,
>(
    client: api::Client<'app, 'port, 'd, I, ID, D, S>,
    params: impl Borrow<Q::Params<'p>>,
    output: K,
) -> Single<'app, 'port, 'd, I, D, X, false, ID, <S::Frame as api::Frame>::Body<'d, Q, true>, K> {
    let port = client.port;
    let (frame, clock) = client.input.into_parts(port.deadline);
    match api::Frame::typed::<Q, I, true>(frame, &port.requests, params) {
        Ok(frame) => Operation::encoded(port, client.target, frame, PhantomData, clock, output),
        Err(error) => Operation::failed(port, error, output),
    }
}

pub(in crate::api) fn request<
    'app,
    'port,
    'd,
    const RECOVER: bool,
    I: Instance,
    D: Route<'d, ID>,
    const ID: u8,
>(
    client: api::Client<'app, 'port, 'd, I, ID, D, impl api::Input<'d>>,
    stmt: request::Request<'_>,
) -> Single<'app, 'port, 'd, I, D, api::ExtractUnit, RECOVER, ID> {
    let port = client.port;
    let (frame, clock) = client.input.into_parts(port.deadline);
    match stmt.encode(&port.requests, frame) {
        Ok(frame) => Operation::encoded(port, client.target, frame, PhantomData, clock, ()),
        Err(error) => Operation::failed(port, error, ()),
    }
}

pub(in crate::api) fn begin<'app, 'port, 'd, I: Instance<Queries: 'd>, const ID: u8>(
    port: &'port port::Port<'d, I, ID>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    frame: NonEmpty<Span>,
) -> Single<
    'app,
    'port,
    'd,
    I,
    api::Pooled,
    api::ExtractUnit,
    true,
    ID,
    NonEmpty<Span>,
    (),
    Transaction<'d, ID>,
> {
    Operation::encoded(port, api::Pooled, frame, PhantomData, port.deadline, ())
}
