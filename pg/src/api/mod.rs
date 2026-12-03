//! PostgreSQL client capabilities issued by an actual protocol session.
//!
//! A driver-owned port cannot mint a client directly:
//!

use crate::port::{Generation, Instance, Port, Route, Transaction, replies, requests};
use crate::protocol::{encode::bind::owned, value::encode::bind};
use crate::schema::{self, groups, result};
use crate::{Identifier, reply, reply::Error};
use cartel_core::{deadline, reply::recv};
use dope::core::executor::task::{Fiber, context::PollCall, wait};
use dope::core::{
    client,
    driver::{route::KeyTag, schedule::clock::timer},
};
use dope::manifold::{client::conn, network::conn::egress::NonEmpty};
use dope::net::link::egress::data;
use o3::{buffer::pool, mem};
use std::{borrow::Borrow, marker, task::Poll};

use crate::api::task::lease::Lease;
use crate::api::traits::Sealed;

#[derive(Clone, Copy)]
pub struct Pooled;

/// Exact owner-bound destination of one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Target<'d, const ID: u8> {
    conn: conn::Id<'d, KeyTag<ID>>,
    generation: Option<Generation>,
}

impl<'d, const ID: u8> Target<'d, ID> {
    pub(crate) const fn new(conn: conn::Id<'d, KeyTag<ID>>) -> Self {
        Self {
            conn,
            generation: None,
        }
    }
}

impl<'d, const ID: u8> From<Transaction<'d, ID>> for Target<'d, ID> {
    fn from(tx: Transaction<'d, ID>) -> Self {
        Self {
            conn: tx.conn,
            generation: Some(tx.generation),
        }
    }
}

mod request;
pub mod results;
pub mod sql;
pub(crate) mod task;
pub mod traits;
pub mod tx;

impl Sealed for Pooled {}
impl Sealed for Acquired<'_> {}

#[doc(hidden)]
pub struct ExtractAll<T, const ID: u8 = 0>(marker::PhantomData<fn() -> T>);
#[doc(hidden)]
pub struct ExtractUnit<const ID: u8 = 0, const REQUIRED: bool = false>;
#[doc(hidden)]
pub struct ExtractFirst<T>(marker::PhantomData<fn() -> T>);

pub(crate) trait Sync {
    const BOUNDARY: requests::Boundary = requests::Boundary::Close;
    const ACCEPTED: recv::Accepted;
}
impl<T, const ID: u8> Sync for ExtractAll<T, ID> {
    const ACCEPTED: recv::Accepted = recv::Accepted::Complete;
}
impl<const ID: u8, const REQUIRED: bool> Sync for ExtractUnit<ID, REQUIRED> {
    const BOUNDARY: requests::Boundary = if REQUIRED {
        requests::Boundary::Required
    } else {
        requests::Boundary::Close
    };
    const ACCEPTED: recv::Accepted = recv::Accepted::Unit;
}
impl<T, const ID: u8> Sync for ExtractFirst<Result<T, reply::Error<'_, ID>>> {
    const ACCEPTED: recv::Accepted = recv::Accepted::First;
}

pub struct Acquired<'d> {
    pub(in crate::api) frame: pool::Span,
    pub(in crate::api) alarm: timer::Alarm<'d, true>,
}

pub trait Input<'d>: Sealed + Sized {
    type Frame: Frame;
    type Clock: Into<task::Due<'d>> + deadline::Start<'d>;

    fn into_parts(self, source: deadline::Source<'d>) -> (Self::Frame, Self::Clock);
}

impl<'d> Input<'d> for () {
    type Frame = ();
    type Clock = deadline::Source<'d>;

    fn into_parts(self, source: Self::Clock) -> ((), Self::Clock) {
        ((), source)
    }
}

impl<'d> Input<'d> for Acquired<'d> {
    type Frame = pool::Span;
    type Clock = timer::Alarm<'d, true>;

    fn into_parts(self, _: deadline::Source<'d>) -> (Self::Frame, Self::Clock) {
        (self.frame, self.alarm)
    }
}

pub trait Frame: Sealed {
    type Body<'d, Q: schema::TypedQuery>: Wire<'d>;

    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error>;

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error>;
}

impl Frame for () {
    type Body<'d, Q: schema::TypedQuery> = Q::Wire<'d>;

    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error> {
        requests::try_acquire(pool)
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error> {
        <Q::Wire<'d> as Wire<'d>>::encode::<Q, P, CLOSE>(pool, params)
    }
}

impl Frame for pool::Span {
    type Body<'d, Q: schema::TypedQuery> = pool::Span;

    fn try_acquire(self, _: &pool::Pool) -> Result<pool::Span, crate::Error> {
        Ok(self)
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        _: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error> {
        owned::<Q, P, CLOSE>(self, params)
    }
}

pub trait Wire<'d>:
    Sealed + data::raw::Contiguous<'d> + mem::raw::Convert<requests::Frame<'d>> + Sized
{
    const BUFFERED: bool;

    fn encode<
        'p,
        Q: schema::TypedQuery<Wire<'d> = Self>,
        P: Borrow<Q::Params<'p>>,
        const CLOSE: bool,
    >(
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self>, crate::Error>;
}

impl<'d> Wire<'d> for pool::Span {
    const BUFFERED: bool = true;

    fn encode<
        'p,
        Q: schema::TypedQuery<Wire<'d> = Self>,
        P: Borrow<Q::Params<'p>>,
        const CLOSE: bool,
    >(
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self>, crate::Error> {
        owned::<Q, P, CLOSE>(requests::try_acquire(pool)?, params)
    }
}

impl<'d> Wire<'d> for &'d [u8] {
    const BUFFERED: bool = false;

    fn encode<
        'p,
        Q: schema::TypedQuery<Wire<'d> = Self>,
        P: Borrow<Q::Params<'p>>,
        const CLOSE: bool,
    >(
        _: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self>, crate::Error> {
        let _ = bind::<Q>(params.borrow());
        drop(params);
        NonEmpty::<Self>::try_new(const { Q::BIND.wire::<CLOSE>() })
            .map_err(|rejected| crate::Error::RequestLoad(rejected.discard()))
    }
}

/// A route- and driver-lifetime-branded PostgreSQL operation view.
pub struct Client<'app, 'port: 'app, 'd: 'port, I: Instance, const ID: u8 = 0, R = Pooled, S = ()> {
    pub(crate) port: &'port Port<'d, I, ID>,
    pub(crate) bound: client::Bound<'app, 'd, &'port Port<'d, I, ID>>,
    pub(crate) target: R,
    pub(crate) input: S,
}

impl<I: Instance, R: Copy, S: Copy, const ID: u8> Copy for Client<'_, '_, '_, I, ID, R, S> {}
impl<I: Instance, R: Copy, S: Copy, const ID: u8> Clone for Client<'_, '_, '_, I, ID, R, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance, const ID: u8, R: Copy, S: Copy>
    From<&Client<'app, 'port, 'd, I, ID, R, S>> for Client<'app, 'port, 'd, I, ID, R, S>
{
    fn from(client: &Self) -> Self {
        *client
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, R, S>
    Client<'app, 'port, 'd, I, ID, R, S>
where
    R: Route<'d, ID>,
    S: Input<'d>,
{
    pub fn acquire(
        self,
    ) -> impl Fiber<'d, Output = Result<Client<'app, 'port, 'd, I, ID, R, Acquired<'d>>, Error<'d, ID>>>
    where
        Self: Copy,
    {
        task::raw::Acquire::new(self.port, self.bound, self.target)
    }

    pub fn run_group<Q, GroupPath, ItemPath, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
    ) -> impl Fiber<
        'd,
        Output = Result<
            [results::Row<'port, 'd, Q::Row>; N],
            results::GroupFailure<'port, 'd, Q::Row, N, ID>,
        >,
    > + use<'app, 'port, 'd, I, Q, GroupPath, ItemPath, ID, N, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let Self {
            port,
            bound,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(port.deadline);
        task::raw::group::<I, R, Q, GroupPath, ItemPath, ID, N>(
            port, bound, target, params, frame, clock,
        )
    }

    pub fn run_first<Q, GroupPath, ItemPath, T>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<T, Error<'d, ID>>>
    + use<'app, 'port, 'd, I, ID, R, S, Q, GroupPath, ItemPath, T>
    where
        T: results::First<'port, 'd>,
        Q: schema::TypedQuery<Row = T::Row, Result = T::Shape>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<
            I,
            R,
            Q,
            GroupPath,
            ItemPath,
            S::Frame,
            ExtractFirst<Result<T, Error<'d, ID>>>,
            ID,
        >(self.port, self.bound, self.target, params, frame, clock)
    }

    pub fn run_all<Q, GroupPath, ItemPath>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<results::Collection<'port, 'd, Q::Row>, Error<'d, ID>>>
    + use<'app, 'port, 'd, I, ID, R, S, Q, GroupPath, ItemPath>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<I, R, Q, GroupPath, ItemPath, S::Frame, ExtractAll<Q::Row, ID>, ID>(
            self.port,
            self.bound,
            self.target,
            params,
            frame,
            clock,
        )
    }

    pub fn run_command<Q, GroupPath, ItemPath, const REQUIRED: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>
    + use<'app, 'port, 'd, I, ID, R, S, Q, GroupPath, ItemPath, REQUIRED>
    where
        Q: schema::TypedQuery<Row = (), Result = result::Command>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<I, R, Q, GroupPath, ItemPath, S::Frame, ExtractUnit<ID, REQUIRED>, ID>(
            self.port,
            self.bound,
            self.target,
            params,
            frame,
            clock,
        )
    }

    pub fn run_stream<Q, GroupPath, ItemPath>(
        self,
        params: Q::Params<'_>,
    ) -> impl traits::Stream<'d, ID, Item = results::Row<'port, 'd, Q::Row>>
    + use<'app, 'port, 'd, I, ID, R, S, Q, GroupPath, ItemPath>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let Self {
            port,
            bound,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(port.deadline);
        task::Stream::<
            I,
            R,
            results::Row<'port, 'd, Q::Row>,
            ID,
            false,
            true,
            <S::Frame as Frame>::Body<'d, Q>,
        >::typed::<Q, GroupPath, ItemPath, S::Frame>(
            port, bound, target, params, frame, clock
        )
    }

    pub fn command(
        self,
        sql: &str,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let stmt = request::Request::raw(sql);
        task::raw::request::<I, R, ExtractUnit<ID>, false, ID>(
            self.port,
            self.bound,
            self.target,
            stmt,
            frame,
            clock,
        )
    }

    pub fn copy_in(
        self,
        sql: &str,
        data: &[u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let stmt = request::Request::raw_extra(sql, request::Extra::CopyIn { data });
        task::raw::request::<I, R, ExtractUnit<ID>, false, ID>(
            self.port,
            self.bound,
            self.target,
            stmt,
            frame,
            clock,
        )
    }

    pub fn copy_stream(
        self,
        sql: &str,
    ) -> impl traits::Sink<'d, ID> + use<'app, 'port, 'd, I, ID, R, S> {
        let req = request::Request::raw_extra(sql, request::Extra::CopyInOpen);
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::Stream::<I, R, (), ID, true, false>::new(
            self.port,
            self.bound,
            self.target,
            req,
            frame,
            clock,
        )
    }

    pub fn copy_out(
        self,
        sql: &str,
    ) -> impl traits::Stream<'d, ID, Item = replies::Payload<'port, 'd>>
    + use<'app, 'port, 'd, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let stmt = request::Request::raw(sql);
        task::Stream::<I, R, replies::Payload<'port, 'd>, ID, false, false>::new(
            self.port,
            self.bound,
            self.target,
            stmt,
            frame,
            clock,
        )
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, R>
    Client<'app, 'port, 'd, I, ID, R>
where
    R: Route<'d, ID>,
{
    pub fn dropped(self) -> u64 {
        self.port.shared.notifications.dropped()
    }

    pub fn next(self) -> impl Fiber<'d, Output = Result<reply::Notice<'d>, reply::Error<'d, ID>>> {
        results::Next::<'app, 'port, 'd, I, ID> {
            port: self.port,
            waiter: wait::Waiter::new(),
        }
    }

    pub fn listen(
        self,
        channel: Identifier,
    ) -> impl Fiber<
        'd,
        Output = Result<
            tx::Guard<Lease<'app, 'port, 'd, I, R::Pinned, ID>, Identifier>,
            reply::Error<'d, ID>,
        >,
    > {
        let port = self.port;
        let bound = self.bound;
        let target = self.target;
        let stmt = request::Quoted::Listen.request(&channel);
        let opening = task::raw::request::<I, R, ExtractUnit<ID>, true, ID>(
            port,
            bound,
            target,
            stmt,
            (),
            port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let target = target.pin(opening.await?);
            Ok(tx::Guard::named(Lease::new(port, bound, target), channel))
        })
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Client<'app, 'port, 'd, I, ID>
{
    pub fn is_failed(self) -> bool {
        self.port.shared.signals.is_failed()
    }

    pub fn live_count(self) -> usize {
        self.port.shared.index.count()
    }

    pub fn wait_ready(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let Self {
            port,
            bound: _bound,
            ..
        } = self;
        Wait::<'app, 'port, 'd, I, ID> {
            port,
            waiter: wait::Waiter::new(),
        }
    }
}

#[pin_project::pin_project]
struct Wait<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> {
    port: &'port Port<'d, I, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> Fiber<'d>
    for Wait<'app, 'port, 'd, I, ID>
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let shared = &this.port.shared;
        if let Some(error) = shared.signals.failure() {
            waiter.unregister();
            return Poll::Ready(Err(error));
        }
        if shared.index.all_ready() {
            waiter.unregister();
            return Poll::Ready(Ok(()));
        }
        match shared.signals.ready.try_register(waiter, context) {
            Ok(()) => Poll::Pending,
            Err(error) => {
                waiter.unregister();
                Poll::Ready(Err(Error::Wait(error)))
            }
        }
    }
}
