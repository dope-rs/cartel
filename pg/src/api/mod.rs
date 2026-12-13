//! PostgreSQL client capabilities issued by an actual protocol session.
//!
//! A driver-owned port cannot mint a client directly:
//!

use crate::{
    Name, RequestFrame, Responses,
    api::{
        task::{lease::Lease, sealed},
        traits::Sealed,
    },
    port::{
        Instance, Port,
        ready::{
            PickPolicy,
            targets::{Route, Transaction},
        },
        replies::{ReplyFailure, groups},
        requests,
    },
    reply::{Error, Notice},
    schema::{self, result},
};
use cartel_core::{deadline, frame::Sensitivity, reply::store::Pending};
use dope::{
    core::{client, driver::schedule::clock::timer},
    manifold::network::conn::egress::NonEmpty,
};
use dope_fiber::task::{Fiber, context::PollCall, wait};
use o3::{
    buffer::pool::Span,
    mem::slot::{self, Occupied},
};
use results::group;
use std::{cell::Cell, marker, mem::MaybeUninit, task::Poll};

type Registration<'p, 'd, const N: usize, const ID: u8> = Pending<&'p Responses<'d, ID>, N>;

type Rows<'p, 'd, T, const N: usize> = slot::Packed<
    results::Row<'p, 'd, T>,
    group::Outcome<results::Row<'p, 'd, T>, ReplyFailure<'d>>,
    N,
>;
type Output<'p, 'd, T, const N: usize, const ID: u8> =
    slot::Product<(), (), Rows<'p, 'd, T, N>, group::Meta<'d, ID>>;

type Group<'out, 'port, 'd, T, const N: usize, const ID: u8> = Result<
    Occupied<'out, [results::Row<'port, 'd, T>; N]>,
    group::Failure<'out, 'port, 'd, T, N, ID>,
>;

#[derive(Clone, Copy)]
pub struct Pooled;

mod target;
pub use target::Target;

mod request;
pub mod results;
pub mod sql;
pub mod task;
pub mod traits;
pub mod tx;

impl Sealed for Pooled {}
impl<I> Sealed for Acquired<'_, I> {}

#[doc(hidden)]
pub struct ExtractAll<T>(marker::PhantomData<fn() -> T>);
#[doc(hidden)]
pub struct ExtractUnit<const REQUIRED: bool = false>;
#[doc(hidden)]
pub struct ExtractFirst<T>(marker::PhantomData<fn() -> T>);

pub struct Acquired<'d, I> {
    pub(in crate::api) frame: requests::Buffer<I>,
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

impl<'d, I: Instance> Input<'d> for Acquired<'d, I> {
    type Frame = requests::Buffer<I>;
    type Clock = timer::Alarm<'d, true>;

    fn into_parts(self, _: deadline::Source<'d>) -> (Self::Frame, Self::Clock) {
        (self.frame, self.alarm)
    }
}

mod frame;
pub use frame::Frame;

pub trait Wire<'d>: Sealed + Sized {
    fn into_frame(self) -> NonEmpty<RequestFrame<'d>>;
}

impl<'d> Wire<'d> for NonEmpty<Span> {
    fn into_frame(self) -> NonEmpty<RequestFrame<'d>> {
        self.with_return(Sensitivity::Plain.policy()).owned()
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

impl<I: Instance, const ID: u8, R: Copy, S: Copy> From<&Self> for Client<'_, '_, '_, I, ID, R, S> {
    fn from(client: &Self) -> Self {
        *client
    }
}

impl<'port, I: Instance<Policy = PickPolicy>, const ID: u8, R, S>
    Client<'_, 'port, '_, I, ID, R, S>
{
    pub const fn policy(&self) -> &'port Cell<PickPolicy> {
        self.port.shared.index.policy()
    }
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, const ID: u8, R, S>
    Client<'app, 'port, 'd, I, ID, R, S>
where
    R: Route<'d, ID>,
    S: Input<'d>,
{
    pub fn acquire(
        self,
    ) -> impl Fiber<'d, Output = Result<Client<'app, 'port, 'd, I, ID, R, Acquired<'d, I>>, Error<'d, ID>>>
    where
        Self: Copy,
    {
        sealed::Acquire::new(self.port, self.bound, self.target)
    }

    pub fn run_group<'out, Q, GroupPath, ItemPath, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
        output: &'out mut MaybeUninit<Output<'port, 'd, Q::Row, N, ID>>,
    ) -> impl Fiber<'d, Output = Group<'out, 'port, 'd, Q::Row, N, ID>>
    + use<'out, 'app, 'port, 'd, I, Q, GroupPath, ItemPath, ID, N, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::Contains<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let output = Some(output);
        match groups::prepare::<Q, ID, N>(self.port, params, frame) {
            Ok((frame, mode)) => {
                sealed::Operation::encoded(self.port, self.target, frame, mode, clock, output)
            }
            Err(error) => sealed::Operation::failed(self.port, error, output),
        }
    }

    pub fn run_first<Q, GroupPath, ItemPath, T>(
        self,
        params: Q::Params<'_>,
    ) -> impl Fiber<'d, Output = Result<T, Error<'d, ID>>>
    + use<'app, 'port, 'd, I, ID, R, S, Q, GroupPath, ItemPath, T>
    where
        T: results::First<'port, 'd>,
        Q: schema::TypedQuery<Row = T::Row, Result = T::Shape>,
        I::Queries: schema::Contains<(Q, GroupPath, ItemPath)>,
    {
        sealed::typed::<I, R, Q, S, ExtractFirst<T>, ID, _>(self, params, ())
    }
}

impl<'app, 'port, 'd, I: Instance, const ID: u8, R: Route<'d, ID>, S: Input<'d>>
    Client<'app, 'port, 'd, I, ID, R, S>
{
    #[dope_fiber::fiber_fn('d)]
    pub async fn migrate(
        self,
        script: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<(), Error<'d, ID>>
    where
        Self: Copy,
    {
        for sql in script {
            self.command(sql.as_ref()).await?;
        }
        Ok(())
    }

    pub fn command(
        self,
        sql: &str,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, ID, R, S>
    {
        sealed::request::<false, _, _, ID>(self, request::Request::raw(sql))
    }
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, const ID: u8, R> Client<'app, 'port, 'd, I, ID, R>
where
    R: Route<'d, ID>,
{
    pub fn dropped(self) -> u64 {
        self.port.shared.notifications.dropped()
    }

    pub fn next(self) -> impl Fiber<'d, Output = Result<Notice<'d>, Error<'d, ID>>> {
        results::Next::<'app, 'port, 'd, I, ID> {
            port: self.port,
            waiter: wait::Waiter::new(),
        }
    }

    pub fn listen<N: Name>(
        self,
        channel: N,
    ) -> impl Fiber<
        'd,
        Output = Result<
            tx::Guard<Lease<'app, 'port, 'd, I, R::Pinned, ID>, N, true>,
            Error<'d, ID>,
        >,
    > {
        tx::opened(self, channel, request::Quoted::Listen)
    }
}

impl<'app, 'port, 'd, I: Instance, const ID: u8> Client<'app, 'port, 'd, I, ID> {
    pub fn begin(
        self,
    ) -> impl Fiber<
        'd,
        Output = Result<
            tx::Guard<Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>>,
            Error<'d, ID>,
        >,
    >
    where
        I::Queries: 'd,
    {
        tx::Options::DEFAULT.open::<true, _, ID>(self.port, self.bound)
    }

    pub fn is_failed(self) -> bool {
        self.port.shared.signals().is_failed()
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
struct Wait<'app, 'port: 'app, 'd: 'port, I: Instance, const ID: u8> {
    port: &'port Port<'d, I, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'d, I: Instance, const ID: u8> Fiber<'d> for Wait<'_, '_, 'd, I, ID> {
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let shared = &this.port.shared;
        if let Some(error) = shared.signals().failure() {
            waiter.unregister();
            return Poll::Ready(Err(error));
        }
        if shared.index.all_ready() {
            waiter.unregister();
            return Poll::Ready(Ok(()));
        }
        match shared.signals().ready.try_register(waiter, context) {
            Ok(()) => Poll::Pending,
            Err(error) => {
                waiter.unregister();
                Poll::Ready(Err(Error::Wait(error)))
            }
        }
    }
}
