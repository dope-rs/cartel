use crate::common::session;
use crate::common::topology;
use cartel_redis::client;
use cartel_redis::client::plan;
use cartel_redis::protocol::parser::frame::Plan;
use cartel_redis::protocol::parser::storage;
use cartel_redis::{Error, request, value::reply::Failure};
use dope::core::executor::Build as _;
use dope::manifold;
use dope::{
    core::driver::{route::Id, schedule::clock::timer::Exhausted},
    core::executor::session::PROPAGATE,
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{harness::GUARD, reclaim::Reports};
use std::net::SocketAddr;
use std::pin::pin;

pub mod common;

#[test]
fn encoding_precedes_timer() {
    let config = session::BASE.build().expect("Redis configuration");
    let prepared =
        topology::Prepared::try_new(config, SocketAddr::from(([127, 0, 0, 1], 0)), Plan::new())
            .expect("Redis topology")
            .into_parts();
    let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
    ().run(
        prepared.0,
        (),
        prepared.1,
        &mut reports,
        |node, _, core| {
            let client::Node {
                config,
                set,
                plan,
                init,
            } = node;
            let mut parser = storage::Storage::default();
            let root = cartel_redis::Port::<0>::try_new(&config, &mut parser, core.driver())
                .map_err(manifold::BuildError::Factory)?;
            let root = pin!(root);
            let root = root.as_ref().get_ref();
            let host = root
                .try_bind::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
                    &config,
                    init,
                    plan,
                    set,
                    core.driver(),
                )
                .map_err(manifold::BuildError::Create)?;
            Ok::<_, manifold::BuildError<plan::Error>>({
                let timer = core.driver().driver_ref().timer();
                PROPAGATE.run_for(core, host, GUARD, |runtime| {
                    let redis = runtime.root_client();
                    let mut alarms = Vec::new();
                    while let Ok(alarm) = timer.try_alarm() {
                        alarms.push(alarm);
                    }
                    assert!(matches!(runtime.drive(redis.del(&[])), Ok(Ok(0))));
                    assert!(matches!(runtime.drive(redis.mset(&[])), Ok(Ok(()))));
                    let empty = runtime
                        .drive(redis.hmget(b"key", &[]))
                        .expect("driver")
                        .ok()
                        .expect("empty fields");
                    assert_eq!(empty.iter().next(), None);
                    assert!(matches!(
                        empty.try_array::<1>(),
                        Err(cartel_redis::value::reply::Decode::ArrayLength {
                            expected: 1,
                            actual: 0
                        })
                    ));
                    let invalid = redis.sequence::<u64, _, 2>(
                        &[b"HSET", b"key"],
                        2,
                        [[b"field", b"value"]].into_iter(),
                    );
                    assert!(matches!(
                        runtime.drive(invalid),
                        Ok(Err(Failure::Control(Error::Request(
                            request::Error::Items {
                                declared: 2,
                                actual: 1,
                            }
                        ))))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.command::<(), _>(&[b"PING"])),
                        Ok(Err(Failure::Control(Error::Deadline(Exhausted::Slots))))
                    ));
                })
            })
        },
        |entry| {
            assert!(
                matches!(entry, Ok(Ok(Ok(())))),
                "Redis scope: {:?}",
                entry.as_ref().err(),
            )
        },
    );
    reports.assert_empty();
}
