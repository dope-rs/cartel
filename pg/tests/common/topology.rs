use crate::common::Runtime;
use cartel_pg::port;
use cartel_pg::port::{Node, config::setup::Plan};
use dope::{
    core::{
        BranchError,
        client::provider::{self, Bind as _, Setup as _},
        dope_sys::io::reactor::event::Report,
        driver::{
            life::domain,
            route::{Id, KeyTag, table::conn::Capacity},
            settings::{self, claim, errors::Claim},
        },
        executor::{
            Build as _,
            session::{self, OBSERVE},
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
    convert::Infallible, fmt::Debug, marker::PhantomData, net::SocketAddr, pin::Pin, time::Duration,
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
    pub fn listener(self: Pin<&Self>) -> Pin<&L> {
        self.project_ref().listener
    }

    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

#[derive(Debug)]
pub enum Error<'a> {
    Prepare(BranchError<health::Error, Claim>),
    Install(manifold::BuildError<port::Build>),
    Reclaim(Result<&'a [<Reports<1> as Report>::Event], &'a reclaim::Error>),
}

#[derive(Debug)]
pub enum Failure {
    Health(health::Error),
    Claim(Claim),
    Native(String),
    Reclaim(Result<Vec<<Reports<2> as Report>::Event>, reclaim::Error>),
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
) -> Result<(settings::Config, Node<I, 0, E>), BranchError<health::Error, Claim>>
where
    E: env::Spec<Wire = Identity>,
    E::Transport: Transport<Addr: Clone>,
{
    let node = plan
        .assemble::<E>(snapshot(address), base, maximum)
        .map_err(BranchError::First)?;
    let layout = claim::Needs::from_tree(&node)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(BranchError::Second)?;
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
    ) -> Result<(), Failure> {
        let address = self.bound.local_addr();
        let node = plan
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot(address),
                Duration::from_millis(1),
                maximum,
            )
            .map_err(Failure::Health)?;
        let peer = server::Plan::<Identity, KeyTag<1>>::new(self.capacity, Identity);
        let routes = Layout::<KeyTag<1>, receive::Owned>::new(self.capacity);
        let layout = claim::Needs::from_tree(&(&node, routes))
            .and_then(|needs| needs.resolve::<Throughput>())
            .map_err(Failure::Claim)?;
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut place = domain::Place::default();
        match ().try_build(layout, &mut place) {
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
                    OBSERVE
                        .run_for(stage, app, GUARD, |runtime| {
                            scenario(runtime);
                            Ok::<_, Infallible>(())
                        })
                        .map_err(Run)
                },
                &mut reports,
                |reports, result| {
                    provider::Diagnostic::finish(reports, result, |_, result| {
                        reported("peer session", result)
                    })
                },
            ),
        }?;
        match reports.into_events() {
            Ok(events) if events.is_empty() => Ok(()),
            failure => Err(Failure::Reclaim(failure)),
        }
    }
}

pub(crate) fn reported<B: Debug, R, E: Debug>(
    context: &str,
    result: Result<R, provider::Diagnostic<'_, B, R, E>>,
) -> Result<R, Failure> {
    result.map_err(|error| {
        let output = error.output.map(|result| result.map(|_| ()));
        Failure::Native(format!("{context}: {:?}, output {output:?}", error.cause))
    })
}

pub(crate) fn try_run<I: port::Instance, Timing: timing::Policy, R>(
    plan: Plan<I>,
    address: SocketAddr,
    backoff: (u64, u64),
    timing: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut Runtime<'app, 'life, 'port, 'd, I, Timing>,
    ) -> R,
) -> Result<R, Failure> {
    session::<false, _, _, _, Infallible, _>(
        plan,
        address,
        backoff,
        timing,
        |runtime| Ok(scenario(runtime)),
        |result| match result {
            Err(provider::Diagnostic {
                cause: provider::Cause::Build(Error::Prepare(error)),
                ..
            }) => Err(match error {
                BranchError::First(error) => Failure::Health(*error),
                BranchError::Second(error) => Failure::Claim(*error),
            }),
            result => reported("PostgreSQL topology", result),
        },
    )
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
    finish: impl for<'a> FnOnce(Result<R, provider::Diagnostic<'a, Error<'a>, R, E>>) -> T,
) -> T {
    let prepared = match try_new::<_, Bundle<Tcp, Identity, Throughput, Timing>>(
        plan,
        address,
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    ) {
        Ok(prepared) => prepared,
        Err(error) => return finish(Err(provider::Diagnostic::build(&Error::Prepare(error)))),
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
            let (port, pending) = prepared
                .1
                .prepare(&mut (), stage.driver())
                .map_err(|error| Build(Error::Install(manifold::BuildError::Factory(error))))?;
            let host = port
                .bind(pending, stage.driver())
                .map_err(|error| Build(Error::Install(manifold::BuildError::Create(error))))?;
            OBSERVE.run_for(stage, host, GUARD, scenario).map_err(Run)
        },
        &mut reports,
        |reports, result| {
            provider::Diagnostic::finish(reports, result, |reports, result| {
                if RECLAIM_FIRST
                    || matches!(
                        &result,
                        Ok(_)
                            | Err(provider::Diagnostic {
                                cause: provider::Cause::Output(_),
                                ..
                            })
                    )
                {
                    match reports.events() {
                        Ok([]) => {}
                        failure => {
                            return finish(Err(provider::Diagnostic::build(&Error::Reclaim(
                                failure,
                            ))));
                        }
                    }
                }
                finish(result)
            })
        },
    )
}
