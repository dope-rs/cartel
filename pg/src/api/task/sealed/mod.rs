use crate::port::{
    ready::targets::{Candidate, Route},
    replies::groups,
};
mod acquire;
mod each;
mod fiber;
pub(crate) mod storage;
use crate::{
    api::{self, task::lease, traits::Sync},
    port::{self, Instance},
    reply,
};
pub(in crate::api) use acquire::Acquire;
use cartel_core::{deadline, reply::order};
use dope::{core::driver::schedule::clock::timer, manifold::network::conn::egress::NonEmpty};
use dope_fiber::task::{Fiber, context::Context, wait};
use std::{
    array::IntoIter,
    borrow::Borrow,
    marker::PhantomData,
    mem::MaybeUninit,
    pin::Pin,
    task::{Poll, ready},
};
use storage::{Active, Storage};

type Receiver<'p, 'd, M, G, const N: usize, const ID: u8> =
    port::Receiving<'p, 'd, G, N, ID, <M as port::Mode<'p, 'd, N, ID>>::Observer>;

#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct Operation<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D,
    B,
    M: port::Mode<'port, 'd, N, ID>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
    A = timer::Alarm<'d>,
> {
    port: &'port port::Port<'d, I, ID>,
    state: Storage<(D, B, M), Receiver<'port, 'd, M, G, N, ID>, A>,
    output: K,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<
    'port,
    'd,
    I: Instance,
    D,
    B,
    M: port::Mode<'port, 'd, N, ID>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
    A,
> Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K, A>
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
    ) -> Self
    where
        A: From<timer::Alarm<'d>>,
    {
        match clock.reserve() {
            Ok(alarm) => Self {
                port,
                state: Storage::encoded((target, frame, mode), alarm.into()),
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

type Response<'d, T, const ID: u8> = Poll<Result<T, reply::Error<'d, ID>>>;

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
    A,
> Single<'_, 'port, 'd, I, D, X, RECOVER, ID, B, K, G, A>
{
    fn receive<'s, 'target, const EXPIRED: bool>(
        state: &'s mut Marked<'port, 'd, D, B, X, G, ID, A>,
        port: &'port port::Port<'d, I, ID>,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Response<'d, Received<'s, 'port, 'd, D, B, X, G, ID, A>, ID>
    where
        'port: 'target,
        A: storage::Clock<'d>,
        G: port::Start<'port, 'd, ID, I::Policy, D>,
    {
        let (active, elapsed) = ready!(state.admit::<_, EXPIRED>(port, cx, waiter))?;
        let Some(elapsed) = elapsed else {
            return Poll::Ready(Ok(Received(active)));
        };
        let (target, entry, alarm) = active.take();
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

type Frame<D, B, X> = (D, B, PhantomData<fn() -> X>);
type Reply<'p, 'd, G, const ID: u8> = port::Receiving<'p, 'd, G, 0, ID>;
type Marked<'port, 'd, D, B, X, G, const ID: u8, A> =
    Storage<Frame<D, B, X>, Reply<'port, 'd, G, ID>, A>;

pub struct Received<'s, 'port, 'd, D, B, X: Sync, G, const ID: u8, A = timer::Alarm<'d>>(
    Active<'s, Frame<D, B, X>, Reply<'port, 'd, G, ID>, A>,
);

impl<'s, 'port, 'd, D, B, X: Sync, G: Copy, const ID: u8, A>
    Received<'s, 'port, 'd, D, B, X, G, ID, A>
{
    pub(crate) fn complete(&mut self) -> &mut api::Registration<'port, 'd, 0, ID> {
        self.0.terminal()
    }

    pub(crate) fn finish(self) {
        let (_, terminal, mate) = self.0.take();
        terminal.retire();
        drop(mate);
    }

    pub(crate) fn collected(self) {
        self.0.collected();
    }
}

#[pin_project::pinned_drop]
impl<
    'port,
    'd,
    I: Instance,
    D,
    B,
    M: port::Mode<'port, 'd, N, ID>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
    A,
> PinnedDrop for Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K, A>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let Some(mut active) = this.state.received() {
            let (target, observer, terminal) = active.group();
            if RECOVER {
                target.abort::<false>(*this.port, crate::Error::Closed);
            }
            for owner in observer {
                groups::Collector::release(owner.into_unique(), &this.port.responses);
            }
            terminal.retire_group();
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
    groups::Writer<'port, 'd, N, ID>,
    conn::Id<'d, KeyTag<ID>>,
    false,
    ID,
    N,
    Option<&'out mut MaybeUninit<api::Output<'port, 'd, T, N, ID>>>,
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
    A = timer::Alarm<'d>,
> = Operation<'app, 'port, 'd, I, D, B, PhantomData<fn() -> X>, G, RECOVER, ID, 0, K, A>;

pub(crate) fn repeat<'a, 'p, 'app, 'port, 'd, I, R, Q, X, O, const ID: u8, const N: usize>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    params: &'a [Q::Params<'p>; N],
) -> impl Fiber<'d, Output = O>
where
    I: Instance<Queries: 'd>,
    R: Route<'d, ID>,
    Q: schema::TypedQuery,
    X: port::Read<'port, 'd, ID, Row = Q::Row, Shape = Q::Result>,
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
            each::collect::<I, _, Q, X, ID, N>(client, params).await
        } else {
            each::collect::<I, R, Q, X, ID, N>(client, params).await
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
    X: port::Read<'port, 'd, ID, Row = Q::Row, Shape = Q::Result>,
    const ID: u8,
    K,
>(
    client: api::Client<'app, 'port, 'd, I, ID, D, S>,
    params: impl Borrow<Q::Params<'p>>,
    output: K,
) -> Single<'app, 'port, 'd, I, D, X, false, ID, <S::Frame as api::Frame>::Body<'d, Q, true>, K> {
    let port = client.port;
    let (frame, clock) = client.input.into_parts(port.deadline);
    match api::Frame::typed::<Q, I, true>(frame, &port.requests.frames, params) {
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
    match stmt.encode(&port.requests.frames, frame) {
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
