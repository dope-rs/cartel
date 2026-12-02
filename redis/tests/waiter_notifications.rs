use cartel_redis::client::settings::init::Plan;
use common::{session, topology};
use dope::core::driver::life::creation;
use dope::core::executor::task::{Join, time::sleep::Sleep};
use dope::{
    core::driver::route::Id,
    core::executor::session::Completion,
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{
    fibers::{self, Counted},
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;
use std::{cell::Cell, time::Duration};

pub mod common;

#[test]
fn blocked_lease_waiters_finish_each_notification_round() {
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            session::held::pong_once(&socket)?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok::<_, session::held::Error>(())
        },
        |server| {
            let config = session::config(Positive::from_secs::<1>()).expect("Redis configuration");
            let prepared = topology::try_new::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
                config, server.addr(), Plan::new(),
            ).expect("Redis topology");
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            let mut report = Completion::new();
            creation::try_run(
                prepared.0,
                (),
                (prepared.1, &mut report),
                |(node, report), _, core| {
                    let cartel_redis::client::Node { config, set, plan, init } = node;
                    let mut parser = cartel_redis::protocol::parser::storage::Storage::default();
                    let root = cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                        .map_err(dope::manifold::BuildError::Factory)?;
                    let root = std::pin::pin!(root);
                    let root = root.as_ref().get_ref();
                    let host = root
                        .try_bind::<Bundle<Tcp, Identity, Throughput>, _, _, _>(&config, init, plan, set, &mut core.driver())
                        .map_err(dope::manifold::BuildError::Create)?;
                    Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
                        let timer = core.driver().driver_ref().timer();
                        core.with_quiesce(report, host, GUARD, |runtime| {
                            let redis = runtime.root_client();
                            let mut held = fibers::TEST.try_run(runtime, redis.connection())
                                .expect("acquire runtime").ok().expect("held connection");
                            let polls = [Cell::new(0), Cell::new(0)];
                            let first = Counted::new(dope_fiber::fiber!('_ => async move {
                                drop(redis.connection().await.ok().expect("first connection"));
                            }), &polls[0]);
                            let second = Counted::new(dope_fiber::fiber!('_ => async move {
                                drop(redis.connection().await.ok().expect("second connection"));
                            }), &polls[1]);
                            let observed = &polls;
                            let release = dope_fiber::fiber!('_ => async move {
                                assert!(held.command::<(), _>(&[b"PING"]).await.is_ok());
                                Sleep::new(timer, Duration::from_millis(20)).expect("settle timer").await;
                                let before = observed.each_ref().map(Cell::get);
                                Sleep::new(timer, Duration::from_millis(20)).expect("observe timer").await;
                                for (polls, before) in observed.iter().zip(before) {
                                    assert!(polls.get() <= before + 2, "blocked waiter kept polling");
                                }
                                drop(held);
                            });
                            fibers::TEST.try_run(runtime, Join::new(Join::new(first, second), release))
                                .expect("wake after connection release");
                        })
                    })
                },
                &mut reports,
                |entry| assert!(
                    matches!(entry, Ok(Ok(Ok(())))),
                    "Redis scope: {:?}",
                    entry.as_ref().err().map(creation::Error::cause),
                ),
            );
            assert!(reports.events().expect("reclamation events").is_empty());
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("Redis peer");
}
