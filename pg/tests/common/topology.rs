use crate::common::postgres;
use cartel_pg::port::{self, config};
use dope::{
    core::{
        client::provider,
        driver::{life::creation, route::Id, settings, settings::claim, settings::errors::Claim},
        executor::{
            Build as _,
            session::{self, Session},
        },
    },
    manifold::network::wire::Identity,
    manifold::{
        self,
        app::env::{self, Bundle},
        service::{self, health},
        timing::{self, Throughput},
    },
    net::{Transport, tcp::Tcp},
};
use dope_test::{
    harness::{GUARD, peer},
    reclaim::Reports,
};
use std::{
    convert::Infallible,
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
    pub fn new(connect: C, listener: L) -> Self {
        Self {
            connector: connect,
            listener,
            scope: PhantomData,
        }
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
    Peer(peer::Spawn),
    Reclaim(Reports<1>),
    Finish(peer::Finish),
    Script(postgres::Error),
}

pub(crate) fn try_new<I: port::Instance, E>(
    plan: port::Plan<I>,
    address: <E::Transport as Transport>::Addr,
    base: Duration,
    maximum: Duration,
) -> Result<(settings::Config, port::Node<I, 0, E>), Error>
where
    E: env::Spec<Wire = Identity>,
    E::Transport: Transport<Addr: Clone>,
{
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address.clone(), address),
    );
    let node = plan
        .assemble::<E>(snapshot, base, maximum)
        .map_err(Error::Health)?;
    let layout = claim::Needs::from_tree(&node)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(Error::Claim)?;
    Ok((layout, node))
}

pub(crate) fn try_run<I: port::Instance, Timing: timing::Policy, R, T>(
    plan: port::Plan<I>,
    address: SocketAddr,
    (base_ms, max_ms): (u64, u64),
    _: Timing,
    scenario: impl for<'app, 'life, 'port, 'd> FnOnce(
        &mut session::App<
            'app,
            'life,
            'd,
            <port::Port<'d, I> as provider::Bind<
                'd,
                port::Prepared<0, Bundle<Tcp, Identity, Throughput, Timing>>,
            >>::Root<'port>,
            Reports<1>,
        >,
    ) -> R,
    finish: impl for<'error> FnOnce(
        Result<
            Result<Result<R, session::Error<R>>, manifold::BuildError<port::Build>>,
            creation::Cause<'error, &'error Infallible>,
        >,
    ) -> T,
) -> Result<T, Error> {
    let prepared = try_new::<_, Bundle<Tcp, Identity, Throughput, Timing>>(
        plan,
        address,
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    )?;
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    let result = ().run(
        prepared.0,
        (),
        (),
        &mut reports,
        |(), _, stage| {
            let port::Node {
                settings,
                set,
                plan,
            } = prepared.1;
            let (port, logic, ingress) = settings
                .prepare(stage.driver())
                .map_err(manifold::BuildError::Factory)?;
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
                .map_err(manifold::BuildError::Create)?;
            Ok::<_, manifold::BuildError<port::Build>>(Session::run_for(
                stage, host, GUARD, scenario,
            ))
        },
        finish,
    );
    match reports.events() {
        Ok([]) => Ok(result),
        _ => Err(Error::Reclaim(reports)),
    }
}
