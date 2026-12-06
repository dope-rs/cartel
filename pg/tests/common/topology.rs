use crate::common::Runtime;
use cartel_pg::port::{self, config};
use cartel_pg::port::{Node, config::setup::Plan};
use dope::{
    core::{
        client::provider::{self, Bind as _, Setup as _},
        dope_sys::io::reactor::event::Report,
        driver::{
            life::domain,
            route::{Id, KeyTag, table::conn::Capacity},
            settings::{self, claim, errors::Claim},
        },
        executor::{
            Build as _,
            session::{self, Observed},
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
    harness::GUARD,
    reclaim::{self, Reports},
};
use listener::topology::Layout;
use o3::alloc;
use std::{
    convert::Infallible,
    fmt::Debug,
    io::{self, Write as _},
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
pub enum Error<'a> {
    Health(health::Error),
    Claim(Claim),
    Credentials(cartel_pg::ConfigError),
    Config(config::Error),
    Install(manifold::BuildError<port::Build>),
    Reclaim(Result<&'a [<Reports<1> as Report>::Event], &'a reclaim::Error>),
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
) -> Result<(settings::Config, Node<I, 0, E>), Error<'static>>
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
    pub fn run<I: port::Instance>(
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
    ) {
        let address = self.bound.local_addr();
        let node = plan
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot(address),
                Duration::from_millis(1),
                maximum,
            )
            .expect("peer endpoints");
        let peer = server::Plan::<Identity, KeyTag<1>>::new(self.capacity, Identity);
        let routes = Layout::<KeyTag<1>, receive::Owned>::new(self.capacity);
        let layout = claim::Needs::from_tree(&(&node, routes))
            .and_then(|needs| needs.resolve::<Throughput>())
            .expect("peer capacity");
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut place = domain::Place::default();
        let success = match ().try_build(layout, &mut place) {
            Err(error) => reported::<Setup, (), Infallible>(
                "peer driver",
                Err(provider::Diagnostic::create(&error)),
            ),
            Ok(native) => native.observe(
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
                    Observed::run_for(stage, app, GUARD, |runtime| {
                        scenario(runtime);
                        Ok::<_, Infallible>(())
                    })
                    .map_err(Run)
                },
                &mut reports,
                |reports, result| {
                    provider::finish(reports, result, |_, result| {
                        reported("peer session", result)
                    })
                },
            ),
        };
        success.expect("peer session");
        reports.assert_empty();
    }
}

pub(crate) fn reported<B: Debug, R, E: Debug>(
    context: &str,
    result: provider::Finished<'_, B, R, E>,
) -> Option<R> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            let _ = writeln!(io::stderr(), "{context}: {:?}", error.cause);
            None
        }
    }
}

#[track_caller]
pub(crate) fn run<I: port::Instance, Timing: timing::Policy, R>(
    plan: Plan<I>,
    address: SocketAddr,
    backoff: (u64, u64),
    timing: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> R,
) -> R {
    session::<false, _, _, _, Infallible, _>(
        plan,
        address,
        backoff,
        timing,
        |runtime| Ok(scenario(runtime)),
        |result| reported("PostgreSQL topology", result),
    )
    .expect("PostgreSQL topology")
}

pub(crate) fn session<
    const RECLAIM_FIRST: bool,
    I: port::Instance,
    Timing: timing::Policy,
    R,
    E,
    T,
>(
    plan: Plan<I>,
    address: SocketAddr,
    (base_ms, max_ms): (u64, u64),
    _: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> Result<R, E>,
    finish: impl for<'a> FnOnce(provider::Finished<'a, Error<'a>, R, E>) -> T,
) -> T {
    let prepared = match try_new::<_, Bundle<Tcp, Identity, Throughput, Timing>>(
        plan,
        address,
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    ) {
        Ok(prepared) => prepared,
        Err(error) => return finish(Err(provider::Diagnostic::build(&error))),
    };
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    let mut place = domain::Place::default();
    let native = match ().try_build(prepared.0, &mut place) {
        Ok(native) => native,
        Err(error) => return finish(Err(provider::Diagnostic::create(&error))),
    };
    native.observe(
        (),
        (),
        |(), _, stage| {
            let Node {
                settings,
                set,
                plan,
            } = prepared.1;
            let (port, logic, ingress) = settings
                .prepare(stage.driver())
                .map_err(|error| Build(Error::Install(manifold::BuildError::Factory(error))))?;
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
                .map_err(|error| Build(Error::Install(manifold::BuildError::Create(error))))?;
            Observed::run_for(stage, host, GUARD, scenario).map_err(Run)
        },
        &mut reports,
        |reports, result| {
            if RECLAIM_FIRST || matches!(&result, Ok(Ok((_, None)))) {
                match reports.events() {
                    Ok([]) => {}
                    failure => {
                        return finish(Err(provider::Diagnostic::build(&Error::Reclaim(failure))));
                    }
                }
            }
            provider::finish(reports, result, |_, result| finish(result))
        },
    )
}
