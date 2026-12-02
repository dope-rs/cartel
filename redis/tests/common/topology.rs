use std::net::SocketAddr;

use cartel_redis::{
    client, client::plan, client::settings, client::settings::Config, client::settings::init,
};
use dope::{
    core::driver::route::Id,
    core::executor::session,
    manifold::network::wire::Identity,
    manifold::{app::env, service, timing::Throughput},
    net::{Transport, tcp::Tcp},
};
use dope_test::{harness::GUARD, reclaim::Reports};

pub fn try_new<
    E,
    I: client::ops::scripts::Invocation + Unpin,
    const EXPECTED: i64,
    const COUNT: usize,
>(
    config: Config,
    address: <E::Transport as Transport>::Addr,
    init: init::Plan<I, EXPECTED, COUNT>,
) -> Result<
    (
        dope::core::driver::settings::Config,
        client::Node<0, E, init::Plan<I, EXPECTED, COUNT>>,
    ),
    plan::Error,
>
where
    E: env::Spec<Wire = Identity>,
    E::Transport: Transport<Addr: Clone>,
{
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address.clone(), address),
    );
    let node = plan::Plan::<0>::new(config).assemble::<E, _, _, _>(
        snapshot,
        settings::DEFAULT_BACKOFF,
        settings::DEFAULT_BACKOFF_MAXIMUM,
        init,
    )?;
    let layout = dope::core::driver::settings::claim::Needs::from_tree(&node)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(plan::Error::Connector)?;
    Ok((layout, node))
}

type Env = env::Bundle<Tcp, Identity, Throughput>;

pub fn run(
    config: Config,
    address: SocketAddr,
    test: impl for<'app, 'life, 'port, 'parser, 'd> FnOnce(
        &mut session::App<
            'app,
            'life,
            'd,
            client::Host<
                'port,
                'd,
                0,
                Env,
                init::Plan<
                    std::convert::Infallible,
                    0,
                    0,
                    &'port cartel_redis::Port<'parser, 'd, 0>,
                >,
            >,
            Reports<1>,
        >,
    ),
) -> Reports<1> {
    let prepared =
        try_new::<Env, _, _, _>(config, address, init::Plan::new()).expect("Redis topology");
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    dope_test::run_with(
        prepared.0,
        (),
        (prepared.1, test),
        &mut reports,
        |(node, test), _, core| {
            let cartel_redis::client::Node {
                config,
                set,
                plan,
                init,
            } = node;
            let mut parser = cartel_redis::protocol::parser::storage::Storage::default();
            let root =
                cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                    .map_err(dope::manifold::BuildError::Factory)?;
            let root = std::pin::pin!(root);
            let root = root.as_ref().get_ref();
            let host = root
                .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                .map_err(dope::manifold::BuildError::Create)?;
            Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>(
                core.with_quiesce(host, GUARD, test),
            )
        },
    )
    .expect("Redis build")
    .expect("Redis session");
    reports
}
