use crate::common::{Connector, Runtime, postgres, wire::Counted};
use cartel_pg::port;
use cartel_pg::port::{
    Configured,
    config::setup::{Plan, Prepared},
};
use dope::{
    core::{
        BranchError,
        client::provider::{self, Bind as _, Setup as _},
        dope_sys::io::reactor::event::Report,
        driver::{
            life::{Core, domain},
            route::{Id, KeyTag, table::conn::Capacity},
            schedule::clock::timer::Timer,
            settings::{Profile as _, Receive, Resource, claim, errors::Claim},
        },
        executor::{
            Build as _,
            session::{self, OBSERVE},
        },
        io::socket,
        topology::lending::{
            self,
            Error::{Build, Run},
        },
    },
    manifold::{
        self,
        app::{
            creation,
            env::{Bundle, quota},
            receive::{Delivery, Retained},
        },
        client::side::Disabled,
        network::{
            client::topology::plan::Side,
            listener::{self, handler},
            wire::{self, Identity, domain::Local, open},
        },
        service::{self, bindings::failures, health},
        timing::{self, Throughput},
    },
    net::{self, tcp::Tcp},
    runtime::random::HashState,
};
use dope_fiber::net::server;
use dope_test::{
    harness::{GUARD, peer},
    reclaim::{self, Reports},
};
use listener::topology::Layout;
use o3::alloc;
use std::{
    cell::Cell, convert::Infallible, fmt::Debug, marker::PhantomData, mem::MaybeUninit,
    net::SocketAddr, pin::Pin, time::Duration,
};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, C, L> {
    #[pin]
    #[app]
    connector: C,
    #[pin]
    #[app]
    listener: L,
    #[dispatcher(state)]
    scope: PhantomData<&'d ()>,
}

impl<C, L> App<'_, C, L> {
    pub fn new(host: C, listener: L) -> Self {
        Self {
            connector: host,
            listener,
            scope: PhantomData,
        }
    }

    pub fn listener(self: Pin<&Self>) -> Pin<&L> {
        self.project_ref().listener
    }

    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

#[derive(Debug)]
pub enum Error {
    Prepare(BranchError<health::Error, Claim>),
    Install(manifold::BuildError<port::Build>),
    Reclaim(Result<Vec<<Reports<1> as Report>::Event>, reclaim::Error>),
}

#[derive(Debug)]
pub enum Failure {
    Health(health::Error),
    Claim(Claim),
    Native(String),
    Reclaim(Result<Vec<<Reports<2> as Report>::Event>, reclaim::Error>),
    Peer(peer::Finish),
    Protocol(postgres::Error),
}

impl From<peer::Finish> for Failure {
    fn from(error: peer::Finish) -> Self {
        Self::Peer(error)
    }
}

impl From<postgres::Error> for Failure {
    fn from(error: postgres::Error) -> Self {
        Self::Protocol(error)
    }
}

fn snapshot<T: Clone>(address: T) -> service::Snapshot<service::Endpoint<T, T>> {
    service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address.clone(), address),
    )
}

pub struct Peer<F, P: socket::Prepared = socket::Inet> {
    bound: socket::Listener<P>,
    capacity: Capacity,
    failed: F,
}

#[derive(Debug)]
pub enum Setup {
    Port(port::Build),
    Bind(creation::Error),
    Storage(alloc::Error),
    Adopt(creation::Error),
}

type Listener<'scope, 'w, 'd, T, F> =
    server::Listener<'scope, 'scope, 'w, 'd, KeyTag<1>, T, Identity, F>;

type Host<'pg, 'd, I> = Connector<
    'pg,
    'pg,
    'd,
    Configured<I>,
    Bundle<Tcp, Counted, Throughput>,
    Disabled,
    failures::External<()>,
>;

impl Peer<()> {
    pub fn try_bind(
        capacity: Capacity,
    ) -> Result<Peer<impl for<'w> FnMut(open::Error<'w, Identity>)>, socket::BindError> {
        Ok(Self::new(
            socket::Listener::bind(([127, 0, 0, 1], 0).into())?,
            capacity,
        ))
    }

    pub fn new<P: socket::Prepared>(
        bound: socket::Listener<P>,
        capacity: Capacity,
    ) -> Peer<impl for<'w> FnMut(open::Error<'w, Identity>), P> {
        Peer {
            bound,
            capacity,
            failed: |cause: open::Error<'_, Identity>| cause.eliminate(),
        }
    }
}

impl<F: for<'w> FnMut(open::Error<'w, Identity>)> Peer<F> {
    pub fn try_run<I: port::Instance>(
        self,
        plan: Plan<Configured<I>>,
        maximum: Duration,
        scenario: impl for<'app, 'env, 'pg, 'scope, 'w, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                App<'d, Host<'pg, 'd, I>, Listener<'scope, 'w, 'd, Tcp, F>>,
                Reports<2>,
            >,
        ),
    ) -> Result<(), Failure> {
        let opens = Cell::new(0);
        self.pair::<Tcp, Counted, _>(plan, maximum, |stage, pg, pending, db, listener| {
            let host = pending
                .bind_wire(&pg, Local::new(&opens), (), stage.driver(), db)
                .map_err(|error| Build(Setup::Bind(error)))?;
            OBSERVE
                .run(stage, App::new(host, listener), GUARD, |runtime| {
                    scenario(runtime);
                    Ok(())
                })
                .map_err(Run)
        })?;
        assert!(opens.get() > 0);
        Ok(())
    }
}

impl<P: quota::Family, F: for<'w> FnMut(open::Error<'w, Identity>)> Peer<F, P>
where
    (): handler::For<P>,
{
    pub fn pair<T, W, I>(
        self,
        plan: Plan<I>,
        maximum: Duration,
        run: impl for<'env, 'd, 'scope, 'w> FnOnce(
            &mut Core<'env, 'd, (), Reports<2>>,
            port::Port<'d, I>,
            Prepared<'d, 0, Bundle<T, W, Throughput>, I::Installation>,
            &'d mut <port::Node<I, 0, Bundle<T, W, Throughput>> as Resource>::Domains,
            Listener<'scope, 'w, 'd, T, F>,
        ) -> Observed<(), Infallible, Setup>,
    ) -> Result<(), Failure>
    where
        T: net::Listen<Prepared = P, Addr = P::Local, BoundListener = socket::Listener<P>>,
        W: wire::Spec,
        I: port::Instance,
    {
        let address = self.bound.local_addr();
        let node = plan
            .assemble::<Bundle<T, W, Throughput>>(
                snapshot(address),
                Duration::from_millis(1),
                maximum,
            )
            .map_err(Failure::Health)?;
        let peer = server::Plan::<Identity, KeyTag<1>>::new(self.capacity, Identity);
        let routes = Layout::<KeyTag<1>, Delivery<Retained, false, false>>::new(self.capacity);
        let layout = claim::Needs::from_tree(&(&node, routes))
            .and_then(|needs| needs.resolve::<Throughput>())
            .map_err(Failure::Claim)?;
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut place = domain::Place::default();
        let mut close = MaybeUninit::uninit();
        let native = ().try_build(layout, &mut place).map_err(|error| {
            describe(
                "peer driver",
                Native::<Setup, (), Infallible>::Create(error),
            )
        })?;
        let outcome = native.run(
            (),
            (node, peer),
            |(node, peer), _, stage, (db, net): &mut (_, ()), seed| {
                let (routes, route) = seed.split().1.split();
                let grant = (routes.split().1.rank::<1>(), net);
                let (pg, pending) = node
                    .open(stage.driver(), route.rank::<0>())
                    .map_err(|error| Build(Setup::Port(error)))?;
                let hash = HashState::new(stage.driver(), listener::Domain::DEFAULT);
                let port = peer
                    .try_build(stage.driver().storage())
                    .map_err(|error| Build(Setup::Storage(error)))?;
                let watch = listener::Watch::new();
                let listener = server::Listener::adopt(
                    &port,
                    server::Config::<T, _> {
                        direct_flights: 0.into(),
                        stream: Default::default(),
                        egress: Default::default(),
                        bound: self.bound,
                        wire: Identity,
                    },
                    self.failed,
                    hash,
                    &watch,
                    stage.driver(),
                    grant,
                )
                .map_err(|error| Build(Setup::Adopt(error)))?;
                run(stage, pg, pending, db, listener)
            },
            &mut reports,
        );
        Native::resolve(outcome, &mut close).map_err(|error| describe("peer session", error))?;
        match reports.into_events() {
            Ok(events) if events.is_empty() => Ok(()),
            failure => Err(Failure::Reclaim(failure)),
        }
    }
}

type Native<'p, B, R, E> = provider::Failure<'p, B, R, E, Infallible, ()>;

pub(crate) fn describe<B: Debug, R, E: Debug>(
    context: &str,
    failure: Native<'_, B, R, E>,
) -> Failure {
    let error = failure.diagnostic();
    let output = error.output.map(|result| result.map(|_| ()));
    Failure::Native(format!("{context}: {:?}, output {output:?}", error.cause))
}

pub(crate) fn try_run<I: port::Instance<Installation = Side>, Timing: timing::Policy, R>(
    plan: Plan<I>,
    address: SocketAddr,
    backoff: (u64, u64),
    timing: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> R,
) -> Result<R, Failure> {
    Scope::<_, Infallible>::default()
        .session::<false, _, _>(plan, address, backoff, timing, |runtime, _| {
            Ok(scenario(runtime))
        })
        .map_err(|error| match error {
            Native::Build(Error::Prepare(BranchError::First(cause))) => Failure::Health(cause),
            Native::Build(Error::Prepare(BranchError::Second(cause))) => Failure::Claim(cause),
            error => describe("PostgreSQL topology", error),
        })
}

type Observed<R, E, B = Error> =
    Result<(Result<R, E>, Option<session::Shutdown>), lending::Error<B, Infallible>>;

pub(crate) struct Scope<R, E> {
    pub(crate) receive: Receive,
    place: domain::Place,
    close: MaybeUninit<domain::Error<Infallible, Observed<R, E>>>,
}

impl<R, E> Default for Scope<R, E> {
    fn default() -> Self {
        Self {
            receive: Throughput::RECEIVE,
            place: domain::Place::default(),
            close: MaybeUninit::uninit(),
        }
    }
}

impl<R, E> Scope<R, E> {
    pub(crate) fn session<
        const FIRST: bool,
        I: port::Instance<Installation = Side>,
        T: timing::Policy,
    >(
        &mut self,
        plan: Plan<I>,
        address: SocketAddr,
        (base, max): (u64, u64),
        _: T,
        scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
            &mut Runtime<'app, 'life, 'port, 'd, I, T>,
            Timer<'d>,
        ) -> Result<R, E>,
    ) -> Result<R, Native<'_, Error, R, E>> {
        let node = plan
            .assemble::<Bundle<Tcp, Identity, Throughput, T>>(
                snapshot(address),
                Duration::from_millis(base),
                Duration::from_millis(max),
            )
            .map_err(|cause| Native::Build(Error::Prepare(BranchError::First(cause))))?;
        let layout = node
            .config()
            .map_err(|cause| Native::Build(Error::Prepare(BranchError::Second(cause))))?
            .with_receive(self.receive);
        let mut reports = Reports::new(layout, [Id::fixed::<0>()]);
        let native = ().try_build(layout, &mut self.place).map_err(Native::Create)?;
        let outcome = native.run(
            (),
            node,
            |node, _, stage, domains, seed| {
                let (_, route) = seed.split().1.split();
                let (port, pending) = node
                    .prepare(&mut (), stage.driver(), route.rank::<0>())
                    .map_err(|error| Build(Error::Install(manifold::BuildError::Factory(error))))?;
                let host = port
                    .bind((pending, domains), stage.driver())
                    .map_err(|error| Build(Error::Install(manifold::BuildError::Create(error))))?;
                let timer = stage.driver().driver_ref().timer();
                OBSERVE
                    .run(stage, host, GUARD, |runtime| scenario(runtime, timer))
                    .map_err(Run)
            },
            &mut reports,
        );
        let result = Native::resolve(outcome, &mut self.close);
        if !FIRST && !matches!(result, Ok(_) | Err(Native::Output(_))) {
            return result;
        }
        match reports.into_events() {
            Ok(events) if events.is_empty() => result,
            failure => Err(Native::Build(Error::Reclaim(failure))),
        }
    }
}
