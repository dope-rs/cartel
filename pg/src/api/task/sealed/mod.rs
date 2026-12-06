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
use each::Query;
use std::{
    array::IntoIter,
    borrow::Borrow,
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr,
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

union Values<'p, 'd: 'p, D, B, M: port::raw::Mode<'p, 'd, N>, G, const N: usize> {
    active: ManuallyDrop<port::raw::Transfer<'p, 'd, D, B, M, G, N>>,
    failed: crate::Error,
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
    port: &'port port::Port<'d, I, ID>,
    phase: Phase,
    value: Values<'port, 'd, D, B, M, G, N>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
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
            phase: Phase::Failed,
            value: Values { failed: error },
            alarm: MaybeUninit::uninit(),
            output,
            waiter: wait::Waiter::new(),
        }
    }

    pub(in crate::api) fn encoded(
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
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    M: port::raw::Mode<'port, 'd, N>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    const N: usize,
    K,
> Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
{
    fn admit<const EXPIRED: bool>(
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
                let expired = EXPIRED
                    || port
                        .deadline
                        .poll(unsafe { this.alarm.assume_init_ref() }, cx)
                        .is_ready();
                return Poll::Ready(Ok(
                    expired.then_some(deadline::Elapsed::new(deadline::RequestPhase::Response))
                ));
            }
            Phase::Failed => {
                *this.phase = Phase::Empty;
                return Poll::Ready(Err(unsafe { this.value.failed }.into()));
            }
            Phase::Empty => unreachable!("phase"),
            Phase::Encoded => {}
        }
        let alarm = unsafe { this.alarm.assume_init_ref() };
        let error = if EXPIRED || port.deadline.poll(alarm, cx).is_ready() {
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
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    M: port::raw::Mode<'port, 'd, 0>,
    G: lease::Target<'d, ID>,
    const RECOVER: bool,
    const ID: u8,
    K,
> Operation<'_, 'port, 'd, I, D, B, M, G, RECOVER, ID, 0, K>
{
    fn receive<const EXPIRED: bool>(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), crate::reply::Error<'d, ID>>>
    where
        G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    {
        let Some(elapsed) = ready!(self.as_mut().admit::<EXPIRED>(cx))? else {
            return Poll::Ready(Ok(()));
        };
        let this = self.project();
        *this.phase = Phase::Empty;
        let received = unsafe { &mut *this.value.active.receiving };
        let target = received.target;
        for owner in unsafe { ptr::read(&received.observer) } {
            unsafe { groups::raw::Collector::release(owner, received.terminal.lane()) };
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
        let this = self.project();
        // SAFETY: the final pinned owner holds exactly the resources of its active phase.
        match *this.phase {
            Phase::Empty | Phase::Failed => return,
            Phase::Encoded => unsafe { ManuallyDrop::drop(&mut this.value.active.encoded) },
            Phase::Receiving => {
                let received = unsafe { &mut *this.value.active.receiving };
                if RECOVER {
                    received.target.abort(*this.port, crate::Error::Closed);
                }
                let lane = received.terminal.lane();
                for owner in unsafe { ptr::read(&received.observer) } {
                    unsafe { groups::raw::Collector::release(owner, lane) };
                }
                let (terminal, commands) = unsafe { port::raw::split(&mut received.terminal) };
                for command in commands {
                    command.retire();
                }
                terminal.retire();
            }
        }
        unsafe { this.alarm.assume_init_drop() };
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
    Span,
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
    B = Span,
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

pub(in crate::api) fn typed<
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
) -> Single<'app, 'port, 'd, I, D, X, false, ID, <S::Frame as api::Frame>::Body<'d, Q>, K> {
    let port = client.port;
    let (frame, clock) = client.input.into_parts(port.deadline);
    match api::Frame::typed::<Q, _, true>(frame, &port.requests.frames, params) {
        Ok(frame) => Operation::encoded(port, client.target, frame, PhantomData, clock, output),
        Err(error) => Operation::failed(port, error, output),
    }
}

pub(in crate::api) fn request<
    'app,
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    X: Sync,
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
    Span,
    (),
    Transaction<'d, ID>,
> {
    Operation::encoded(port, api::Pooled, frame, PhantomData, port.deadline, ())
}
