use cartel_redis::client::ops::scripts;
use cartel_redis::protocol::parser::storage;
use dope::core::driver::settings;
use dope::core::driver::settings::claim;
use o3::base::{Either, time::Positive};
use std::pin::pin;
use std::{convert::Infallible, net::SocketAddr};

use crate::common::session::CAPACITIES;
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    client,
    client::plan,
    client::settings::{Builder, Capacities, Config, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM, Error},
};
use dope::{
    core::{
        driver::route::{Id, KeyTag},
        executor::{
            Build as _,
            session::{self, Session},
        },
    },
    manifold::{
        self,
        app::env,
        client::conn::engine::Machine,
        network::wire::Identity,
        service::{self, discover, sync},
        timing::Throughput,
    },
    net::tcp::Tcp,
};
use dope_test::{harness::GUARD, reclaim::Reports};

type Env = env::Bundle<Tcp, Identity, Throughput>;

pub struct Prepared<Init = frame::Plan> {
    layout: settings::Config,
    node: client::Node<0, Env, Init>,
}
impl<Init> Prepared<Init> {
    pub fn into_parts(self) -> (settings::Config, client::Node<0, Env, Init>) {
        (self.layout, self.node)
    }
}
impl<I: scripts::Invocation + Unpin, const EXPECTED: i64, const COUNT: usize>
    Prepared<frame::Plan<I, EXPECTED, COUNT>>
{
    pub fn try_new(
        config: Config,
        address: SocketAddr,
        init: frame::Plan<I, EXPECTED, COUNT>,
    ) -> Result<Self, plan::Error> {
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let node = plan::Plan::<0>::new(config).assemble::<Env, _, _, _>(
            snapshot,
            DEFAULT_BACKOFF,
            DEFAULT_BACKOFF_MAXIMUM,
            init,
        )?;
        let layout = claim::Needs::from_tree(&node)
            .and_then(|needs| needs.resolve::<Throughput>())
            .map_err(plan::Error::Connector)?;
        Ok(Self { layout, node })
    }
}
impl TryFrom<(Config, SocketAddr)> for Prepared {
    type Error = plan::Error;
    fn try_from((config, address): (Config, SocketAddr)) -> Result<Self, Self::Error> {
        Self::try_new(config, address, frame::Plan::new())
    }
}
impl Prepared {
    pub fn try_commands(
        inflight: usize,
        address: SocketAddr,
    ) -> Result<Self, Either<Error, plan::Error>> {
        let config = Builder::new(Capacities {
            inflight,
            admission_waiters: 1,
            response_values: 8,
            response_frame_values: 8,
            ..CAPACITIES
        })
        .window(Positive::from_secs::<1>())
        .build()?;
        Self::try_from((config, address)).map_err(Either::Right)
    }

    pub fn run(
        self,
        test: impl for<'app, 'life, 'port, 'parser, 'd> FnOnce(
            &mut session::App<
                'app,
                'life,
                'd,
                Machine<
                    'port,
                    'd,
                    KeyTag<0>,
                    frame::Plan<Infallible, 0, 0, &'port cartel_redis::Port<'parser, 'd>>,
                    service::Pool<
                        'd,
                        KeyTag<0>,
                        Tcp,
                        sync::Replace,
                        SocketAddr,
                        16,
                        discover::Silent<{ u32::MAX as usize }>,
                    >,
                    Env,
                >,
                Reports<1>,
            >,
        ),
    ) -> Reports<1> {
        let mut reports = Reports::new(self.layout, [Id::fixed::<0>()]);
        ().run(
            self.layout,
            (),
            (self.node, test),
            &mut reports,
            |(node, test), _, core| {
                let client::Node {
                    config,
                    set,
                    plan,
                    init,
                } = node;
                let mut parser = storage::Storage::default();
                let root =
                    cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                        .map_err(manifold::BuildError::Factory)?;
                let root = pin!(root);
                let root = root.as_ref().get_ref();
                let host = root
                    .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                    .map_err(manifold::BuildError::Create)?;
                Ok::<_, manifold::BuildError<plan::Error>>(Session::run_for(
                    core, host, GUARD, test,
                ))
            },
            |result| assert!(matches!(result, Ok(Ok(Ok(())))), "Redis session {result:?}"),
        );
        reports
    }
}
