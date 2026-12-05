use crate::common::{Runtime, postgres};
use cartel_pg::port::{self, config};
use cartel_pg::port::{Node, config::setup::Plan};
use dope::{
    core::{
        client::provider::{self, Bind as _, Setup as _},
        driver::{
            route::{Id, KeyTag, table::conn::Capacity},
            settings::{self, claim, errors::Claim},
        },
        executor::{
            Build as _,
            session::{self, Session},
        },
        io::socket,
        topology::lending::Error::{Build, Run},
    },
    manifold::{
        self,
        app::{
            creation,
            env::{self, Bundle},
            receive,
        },
        network::{
            listener,
            wire::{Identity, open},
        },
        service::{self, health},
        timing::{self, Throughput},
    },
    net::{Transport, tcp::Tcp},
    runtime::random::HashState,
};
use dope_fiber::net::server;
use dope_test::{
    harness::{GUARD, peer},
    reclaim::Reports,
};
use listener::topology::Layout;
use o3::alloc;
use std::{
    convert::Infallible,
    fmt::Debug,
    marker::PhantomData,
    net::SocketAddr,
    pin::{Pin, pin},
    time::Duration,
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

impl<'d, C, L> App<'d, C, L> {
    pub fn listener(self: Pin<&Self>) -> Pin<&L> {
        self.project_ref().listener
    }

    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

#[derive(Debug)]
pub enum Error {
    Health(health::Error),
    Claim(Claim),
    Credentials(cartel_pg::ConfigError),
    Config(config::Error),
    Install(manifold::BuildError<port::Build>),
    Peer(peer::Spawn),
    Reclaim(Reports<1>),
    Finish(peer::Finish),
    Script(postgres::Error),
}

fn snapshot<T: Clone>(address: T) -> service::Snapshot<service::Endpoint<T, T>> {
    service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address.clone(), address),
    )
}

pub(crate) fn try_new<I: port::Instance, E>(
    plan: Plan<I>,
    address: <E::Transport as Transport>::Addr,
    base: Duration,
    maximum: Duration,
) -> Result<(settings::Config, Node<I, 0, E>), Error>
where
    E: env::Spec<Wire = Identity>,
    E::Transport: Transport<Addr: Clone>,
{
    let node = plan
        .assemble::<E>(snapshot(address), base, maximum)
        .map_err(Error::Health)?;
    let layout = claim::Needs::from_tree(&node)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(Error::Claim)?;
    Ok((layout, node))
}

pub struct Peer<F> {
    bound: socket::Listener,
    capacity: Capacity,
    failed: F,
}

#[derive(Debug)]
pub enum Setup {
    Health(health::Error),
    Claim(Claim),
    Port(port::Build),
    Bind(creation::Error),
    Storage(alloc::Error),
    Adopt(creation::Error),
}

impl Peer<()> {
    pub fn try_bind(
        capacity: Capacity,
    ) -> Result<Peer<impl for<'w> FnMut(open::Error<'w, Identity>)>, socket::BindError> {
        Ok(Peer {
            bound: socket::Listener::bind(([127, 0, 0, 1], 0).into())?,
            capacity,
            failed: |cause: open::Error<'_, Identity>| cause.eliminate(),
        })
    }
}

impl<F: for<'w> FnMut(open::Error<'w, Identity>)> Peer<F> {
    pub fn try_run<I: port::Instance>(
        self,
        plan: Plan<I>,
        maximum: Duration,
        scenario: impl for<'app, 'env, 'pg, 'scope, 'w, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                App<
                    'd,
                    crate::common::Connector<'pg, 'd, I, 0, Bundle<Tcp, Identity, Throughput>>,
                    server::Listener<'scope, 'scope, 'w, 'd, KeyTag<1>, Tcp, Identity, F>,
                >,
                Reports<2>,
            >,
        ),
    ) -> Result<Reports<2>, provider::Error<(), Setup, (), Infallible>> {
        let address = self.bound.local_addr();
        let node = plan
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot(address),
                Duration::from_millis(1),
                maximum,
            )
            .map_err(|error| provider::Error::build(Setup::Health(error)))?;
        let peer = server::Plan::<Identity, KeyTag<1>>::new(self.capacity, Identity);
        let routes = Layout::<KeyTag<1>, receive::Owned>::new(self.capacity);
        let layout = claim::Needs::from_tree(&(&node, routes))
            .and_then(|needs| needs.resolve::<Throughput>())
            .map_err(|error| provider::Error::build(Setup::Claim(error)))?;
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let native =
            ().try_build(layout)
                .map_err(|cause| provider::Error::Create {
                    operation: (),
                    cause,
                })?;
        let result = native.run(
            (),
            (),
            |(), _, stage| {
                let (port, pending) = node
                    .prepare(&mut (), stage.driver())
                    .map_err(|error| Build(Setup::Port(error)))?;
                let host = port
                    .bind(pending, stage.driver())
                    .map_err(|error| Build(Setup::Bind(error)))?;
                let hash = HashState::new(stage.driver(), listener::Domain::DEFAULT);
                let port = peer
                    .try_build(stage.driver().storage())
                    .map_err(|error| Build(Setup::Storage(error)))?;
                let watch = listener::Watch::new();
                let listener = server::Listener::adopt(
                    &port,
                    server::Config {
                        direct_flights: 0.into(),
                        bind: address,
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound: self.bound,
                        wire: Identity,
                    },
                    self.failed,
                    hash,
                    &watch,
                    stage.driver(),
                )
                .map_err(|error| Build(Setup::Adopt(error)))?;
                let app = App {
                    connector: host,
                    listener,
                    scope: PhantomData,
                };
                Session::run_for(stage, app, GUARD, |runtime| Ok(scenario(runtime))).map_err(Run)
            },
            &mut reports,
        );
        provider::Error::completed(result)?;
        Ok(reports)
    }
}

pub(crate) fn diagnostic<B: Debug, R, E: Debug>(error: provider::Error<(), B, R, E>) -> String {
    format!("{:?}", error.cause())
}

pub(crate) fn try_run<I: port::Instance, Timing: timing::Policy, R>(
    plan: Plan<I>,
    address: SocketAddr,
    backoff: (u64, u64),
    timing: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> R,
) -> Result<R, provider::Error<(), Error, R, Infallible>> {
    try_session::<false, _, _, _, _, _>(plan, address, backoff, timing, |runtime| {
        Ok(scenario(runtime))
    })
}

pub(crate) fn try_session<
    const RECLAIM_FIRST: bool,
    I: port::Instance,
    Timing: timing::Policy,
    B: From<Error>,
    R,
    E,
>(
    plan: Plan<I>,
    address: SocketAddr,
    (base_ms, max_ms): (u64, u64),
    _: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> Result<R, E>,
) -> Result<R, provider::Error<(), B, R, E>> {
    let prepared = try_new::<_, Bundle<Tcp, Identity, Throughput, Timing>>(
        plan,
        address,
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    )
    .map_err(|error| provider::Error::build(error.into()))?;
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    let native =
        ().try_build(prepared.0)
            .map_err(|cause| provider::Error::Create {
                operation: (),
                cause,
            })?;
    let result = native.run(
        (),
        (),
        |(), _, stage| {
            let Node {
                settings,
                set,
                plan,
            } = prepared.1;
            let (port, logic, ingress) = settings.prepare(stage.driver()).map_err(|error| {
                Build(B::from(Error::Install(manifold::BuildError::Factory(
                    error,
                ))))
            })?;
            let port = pin!(port);
            let port = port.as_ref().get_ref();
            let host = port
                .try_bind::<Bundle<Tcp, Identity, Throughput, Timing>>(
                    logic,
                    ingress,
                    plan,
                    set,
                    stage.driver(),
                )
                .map_err(|error| {
                    Build(B::from(Error::Install(manifold::BuildError::Create(error))))
                })?;
            Session::run_for(stage, host, GUARD, scenario).map_err(Run)
        },
        &mut reports,
    );
    if (RECLAIM_FIRST || matches!(result, Ok(Ok(_)))) && !matches!(reports.events(), Ok([])) {
        return Err(provider::Error::build(Error::Reclaim(reports).into()));
    }
    provider::Error::completed(result)
}
