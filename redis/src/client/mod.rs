//! Redis client capabilities issued by an exact protocol session.
//!
//! Driver storage cannot mint a client before attachment:
//!

use std::{convert::Infallible, mem, time};

use dope::{
    core::{
        client::{self, provider},
        driver::{
            self,
            route::{self, KeyTag},
            settings::{Resource, claim, errors},
        },
    },
    manifold::{
        app::{creation, env},
        client::{conn::engine, session::ingress},
        network::{
            client::topology::plan::{Grant, Plan},
            wire::Identity,
        },
        service::{self, MAX_ENDPOINTS, bindings::failures, discover, sync},
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};
use dope_fiber::task::Fiber;
use o3::{
    base::cell::region,
    buffer::pool,
    mem::{Lease, Return, lease},
};

use crate::protocol::parser::frame::{self, rows};
use crate::request::batch::{self, Program};
use crate::{
    Port, Response, api,
    port::command::{
        Command,
        sessions::{Change, Conditional, Token},
    },
    protocol::parser::storage,
    request::{self, encode},
};
use conn::acquire;
use conn::tx;
use ops::scripts;

pub mod conn;
pub mod connect;
mod failure;
pub mod ops;
pub mod plan;
pub mod settings;

pub(crate) use failure::{Failure, Recorded};

pub(super) const CONN_LIMIT: usize = u32::MAX as usize;

type Link<const ID: u8> = Plan<KeyTag<ID>, CONN_LIMIT>;
type Addr<E> = <<E as env::Spec>::Transport as net::Transport>::Addr;
type Endpoints<E, const N: usize> = service::Snapshot<service::Endpoint<Addr<E>, Addr<E>>, N>;
type Pool<'d, const ID: u8, E, const N: usize> = service::Pool<
    'd,
    KeyTag<ID>,
    <E as env::Spec>::Transport,
    sync::Replace,
    Addr<E>,
    N,
    discover::Silent<CONN_LIMIT>,
>;

pub struct Node<
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
    Init = frame::Plan,
    const N: usize = MAX_ENDPOINTS,
> {
    pub config: settings::Config,
    pub set: Endpoints<E, N>,
    pub plan: Link<ID>,
    pub init: Init,
}

pub struct Prepared<'d, const ID: u8, E: env::Spec, I, const N: usize> {
    grant: Grant<'d, KeyTag<ID>>,
    ingress: ingress::Plan<ingress::Local>,
    set: Endpoints<E, N>,
    plan: Link<ID>,
    init: I,
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize, const N: usize>
    Node<ID, E, frame::Plan<I, EXPECTED, COUNT>, N>
where
    E: env::Spec<Wire = Identity>,
    I: scripts::Initial + Unpin,
{
    pub fn new(
        config: settings::Config,
        set: Endpoints<E, N>,
        base: time::Duration,
        max: time::Duration,
        init: frame::Plan<I, EXPECTED, COUNT>,
    ) -> Result<Self, plan::Error> {
        Ok(Self {
            plan: Port::<ID>::plan(&config, base, max)?,
            config,
            set,
            init,
        })
    }
}

impl<const ID: u8, E: env::Spec, Init, const N: usize> Resource for Node<ID, E, Init, N> {
    type Domains = <Link<ID> as Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize, const N: usize> provider::Setup
    for Node<ID, E, frame::Plan<I, EXPECTED, COUNT>, N>
where
    E: env::Spec<Wire = Identity>,
    Addr<E>: Eq,
    I: scripts::Initial + Unpin,
{
    type Key = KeyTag<ID>;
    type Error = plan::Error;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Prepared<'d, ID, E, frame::Plan<I, EXPECTED, COUNT>, N>
    where
        Self: 'd;
    type Storage<'d>
        = storage::Storage<'d>
    where
        Self: 'd;
    type Port<'storage, 'd>
        = Port<'storage, 'd, ID>
    where
        Self: 'd,
        'd: 'storage;

    fn prepare<'storage, 'd: 'storage>(
        self,
        storage: &'storage mut Self::Storage<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, <Self::Key as route::Identity>::Path>,
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd,
    {
        let (grant, replies) = Grant::new(seed);
        let port = Port::try_new(&self.config, storage, driver, replies)?;
        let pending = Prepared {
            grant,
            ingress: self.config.memory_bound().ingress.plan(),
            set: self.set,
            plan: self.plan,
            init: self.init,
        };
        Ok((port, pending))
    }
}

impl<'s, 'd: 's, const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize, const N: usize>
    provider::Bind<'d, Prepared<'d, ID, E, frame::Plan<I, EXPECTED, COUNT>, N>> for Port<'s, 'd, ID>
where
    E: env::Spec<Wire = Identity> + 'd,
    Addr<E>: Eq,
    I: scripts::Initial + Unpin + 'd,
{
    type Key = KeyTag<ID>;
    type Domains = <Link<ID> as Resource>::Domains;
    type Error = creation::Error;
    type Root<'port>
        = engine::Machine<
        'port,
        'd,
        engine::Bundle<
            Self::Key,
            frame::Plan<I, EXPECTED, COUNT, &'port Self>,
            Pool<'d, ID, E, N>,
            E,
        >,
    >
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        (pending, domains): (
            Prepared<'d, ID, E, frame::Plan<I, EXPECTED, COUNT>, N>,
            &'d mut Self::Domains,
        ),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        let app = pending.init.bind(self);
        pending
            .plan
            .bind_local(Identity, driver, pending.grant, domains)
            .prepare(pending.ingress, failures::Root, app, pending.set, driver)
    }
}

type RawTarget<T> = Change<T, false, Conditional<true>>;
type RawResponse<'app, 's, 'd, T, R, const ID: u8> =
    Response<'app, 's, 'd, RawTarget<T>, R, ID, Infallible, Token<'app, 's, 'd, ID>>;
type Outcome<'s, 'app, 'd, S, F, const ID: u8> = Result<
    Option<rows::Executed<'s, 'app, 'd, S, F>>,
    tx::Error<crate::ReplyFailure<'app, 'd, ID>>,
>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct GeoUnit<'a>(&'a [u8]);

impl<'a> GeoUnit<'a> {
    pub const fn from_bytes(value: &'a [u8]) -> Self {
        Self(value)
    }
}

const _: () = assert!(size_of::<Option<GeoUnit<'_>>>() == size_of::<&[u8]>());

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GeoCoord {
    pub longitude: f64,
    pub latitude: f64,
}

impl GeoCoord {
    pub fn new(lon: f64, lat: f64) -> Self {
        Self {
            longitude: lon,
            latitude: lat,
        }
    }
}

#[repr(transparent)]
pub struct Redis<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0> {
    pub(super) port: client::Bound<'app, 'd, B, &'app crate::Port<'s, 'd, ID>>,
}

impl<B: ?Sized, const ID: u8> Copy for Redis<'_, '_, '_, B, ID> {}

impl<B: ?Sized, const ID: u8> Clone for Redis<'_, '_, '_, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> AsRef<&'app crate::Port<'s, 'd, ID>>
    for Redis<'app, 's, 'd, B, ID>
{
    fn as_ref(&self) -> &&'app crate::Port<'s, 'd, ID> {
        &self.port
    }
}

impl<B: ?Sized, const ID: u8> Return for Redis<'_, '_, '_, B, ID> {
    type Item = pool::Span;

    fn return_item(self, frame: Self::Item) {
        self.port.discard(frame);
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> {
    pub fn slices<'a, R, const SECRET: bool, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> RawResponse<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => {
                return Command::rejected(Conditional::<true>::change(self, false), error);
            }
        };
        let tail = tail.as_ref();
        let target =
            Conditional::<true>::change(self, !ops::reusable(prefix.iter().chain(tail).copied()));
        Command::new(
            target,
            out.slices::<SECRET, N>(prefix, tail),
            self.port.deadline,
        )
    }

    pub fn eval<R>(self, call: &impl scripts::Invocation) -> Response<'app, 's, 'd, Self, R, ID> {
        match call.prepare() {
            Ok(call) => call.issue(
                self,
                self.port.requests.acquire(call.length),
                self.port.deadline,
            ),
            Err(error) => Command::rejected(self, error),
        }
    }

    pub fn acquire(
        self,
    ) -> impl Fiber<'d, Output = Result<api::Acquired<'d, Lease<Self, lease::Open>>, crate::Error<'d, ID>>>
    {
        acquire::Frame::new(self, &self.port.requests.direct)
    }

    pub fn connection(
        self,
    ) -> impl Fiber<'d, Output = Result<conn::Connection<'app, 's, 'd, B, ID>, crate::Error<'d, ID>>>
    {
        acquire::Acquire::new(self)
    }

    pub fn encode<O>(
        self,
        prepared: Result<
            scripts::Prepared<'_, impl scripts::Sequence, impl scripts::Sequence>,
            request::Error,
        >,
    ) -> impl Fiber<
        'd,
        Output = Result<Command<'app, 's, 'd, Self, O, ID>, crate::ReplyFailure<'app, 'd, ID>>,
    > {
        dope_fiber::fiber!('d => async move {
            let prepared = prepared.map_err(crate::Error::Request)?;
            if let Ok(bound) = self.port.requests.bind_direct(prepared.length) {
                let frame = bound.acquire().ok_or(request::Error::NO_FRAME);
                return Ok(Command::new(
                    self,
                    frame.and_then(|frame| prepared.write(frame)),
                    self.port.deadline,
                ));
            }
            let bound = self
                .port
                .requests
                .bind_bulk(prepared.wire_len())
                .map_err(crate::Error::Request)?;
            let api::Acquired { frame, deadline } = acquire::Frame::new(self, bound).await?;
            Ok(Command::new(self, prepared.write(frame), deadline))
        })
    }

    /// Waits until this client's pool has an active Redis connection.
    pub fn wait_active(self) -> impl Fiber<'d, Output = Result<(), crate::Error<'d, ID>>> {
        acquire::Ready::new(self)
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Redis<'_, '_, '_, ()>>() == word);
    assert!(mem::align_of::<Redis<'_, '_, '_, ()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Redis<'_, '_, '_, ()>>>() == word);
    assert!(!mem::needs_drop::<Redis<'_, '_, '_, ()>>());
};

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> {
    pub fn transaction<const N: usize, P: Program, F: rows::Rows<P::Shape>>(
        self,
        program: batch::Plan<P, F, N>,
    ) -> impl Fiber<'d, Output = Outcome<'s, 'app, 'd, P::Shape, F, ID>> {
        dope_fiber::fiber!('d => async move {
            let conn = self.connection().await.map_err(|cause| tx::Error::Begin(cause.into()))?;
            conn.transaction(program).await
        })
    }
}
