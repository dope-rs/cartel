use cartel_redis::{
    Error, api::Commands as _, client::settings::init::Plan, request, value::reply::Failure,
};
use dope::{
    core::driver::{ route::Id, schedule::clock::timer::Exhausted},
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
    manifold::network::wire::Identity,
    runtime::executor::session::Completion,
};
use dope_fiber::BlockOn as _;
use dope_test::{harness::GUARD, reclaim::Reports};
use o3::base::time::Positive;
use std::{net::SocketAddr, num::NonZero};

pub mod common;

#[test]
fn encoding_failure_precedes_timer_exhaustion() {
    let config = common::session::config(Positive::from_secs::<1>()).expect("Redis configuration");
    let prepared = common::topology::try_new::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
        config,
        SocketAddr::from(([127, 0, 0, 1], 0)),
        Plan::new(),
    )
    .expect("Redis topology");
    let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
    let mut report = Completion::new();
    dope_test::scope::Driver::new(prepared.0).run(
        (), dope_test::scope::Run::new(|_, mut stage| {
            let node = prepared.1;
            {
                let cartel_redis::client::Node { config, set, plan, init } = node;
                let parser = cartel_redis::protocol::parser::storage::Storage::try_new(config.parser())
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
                let hash = dope::runtime::random::HashState::new(&mut stage.driver(), dope::manifold::service::health::Domain::for_id(0));
                let pool = plan.bind(dope::manifold::network::wire::domain::Local::new(Identity), hash)
                    .prepare::<_, _, dope::manifold::service::sync::Replace, _, Bundle<Tcp, Identity, Throughput>, 16>(
                        setup, set, &mut stage.driver(),
                    )
                    .map_err(dope::manifold::BuildError::Create)?;
                let host = dope::manifold::app::Host::new(pool);
                Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
                    let timer = stage.driver().driver_ref().timer();
                    stage.with_quiesce(&mut report, host, GUARD, |mut runtime| {
                        let redis = runtime.root_client();
                        let mut alarms = Vec::new();
                        while let Ok(alarm) = timer.try_alarm() {
                            alarms.push(alarm);
                        }
                        let invalid = redis.hset_iter(
                            b"key",
                            NonZero::new(2).expect("declared count"),
                            [(b"field", b"value")].into_iter(),
                        );
                        assert!(matches!(
                            runtime.block_on(invalid),
                            Ok(Err(Failure::Control(Error::Request(
                                request::Error::Items {
                                    declared: 2,
                                    actual: 1,
                                }
                            ))))
                        ));
                        assert!(matches!(
                            runtime.block_on(redis.ping()),
                            Ok(Err(Failure::Control(Error::Deadline(Exhausted::Slots))))
                        ));
                    })
                })
            }
        }),
        |event| reports.push(event),
        |result| assert!(matches!(result, Ok(Ok(Ok(()))))),
    );
    assert!(reports.events().expect("reclamation events").is_empty());
}
