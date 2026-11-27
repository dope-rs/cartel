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
    test: impl for<'app, 'life, 'port, 'parser, 'w, 'd> FnOnce(
        session::App<
            'app,
            'life,
            'd,
            client::Host<'port, 'parser, 'w, 'd, 0, Env, init::Plan>,
            Reports<1>,
        >,
    ),
) -> Reports<1> {
    let prepared =
        try_new::<Env, _, _, _>(config, address, init::Plan::new()).expect("Redis topology");
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    let mut completion = session::Completion::new();
    dope_test::scope::Driver::new(prepared.0).run(
        (),
        dope_test::scope::Run::new(|_, mut stage| {
            let node = prepared.1;
            {
                let cartel_redis::client::Node {
                    config,
                    set,
                    plan,
                    init,
                } = node;
                let parser =
                    cartel_redis::protocol::parser::storage::Storage::try_new(config.parser())
                        .map_err(cartel_redis::client::plan::Error::from)
                        .map_err(dope::manifold::BuildError::Factory)?;
                let root = cartel_redis::Port::<0>::try_new(config, &parser, &mut stage.driver())
                    .map_err(dope::manifold::BuildError::Factory)?;
                let root = std::pin::pin!(root);
                let root = root.as_ref().get_ref();
                let memory = config.memory_bound().ingress;
                let ingress = dope::manifold::client::session::ingress::Plan::local(
                    dope::manifold::client::session::ingress::Bytes::from_limit(memory.retained),
                    memory.owners,
                );
                let redis_bound = dope::manifold::service::bindings::Bound::bind(root, init);
                let setup = dope::manifold::client::session::Setup::new(redis_bound, ingress);
                let hash = dope::runtime::random::HashState::new(
                    &mut stage.driver(),
                    dope::manifold::service::health::Domain::for_id(0),
                );
                let host = plan
                    .bind(
                        dope::manifold::network::wire::domain::Local::new(Identity),
                        hash,
                    )
                    .prepare::<_, _, dope::manifold::service::sync::Replace, _, Env, 16>(
                        setup,
                        set,
                        &mut stage.driver(),
                    )
                    .map_err(dope::manifold::BuildError::Create)?;
                Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
                    stage.with_quiesce(&mut completion, host, GUARD, test)
                })
            }
        }),
        &mut reports,
        |result| assert!(matches!(result, Ok(Ok(Ok(())))), "Redis scope"),
    );
    reports
}
