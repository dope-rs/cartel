use crate::common::session::held::{self, Socket as _};
use cartel_redis::client;
use cartel_redis::client::plan;
use cartel_redis::protocol::parser::frame::Plan;
use cartel_redis::protocol::parser::storage;
use common::{session, topology};
use dope::core::executor::Build as _;
use dope::core::executor::task::{Join, time::sleep::Sleep};
use dope::manifold;
use dope::{
    core::driver::route::Id,
    core::executor::session::Session,
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{
    fibers::{self, Counted},
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use std::pin::pin;
use std::{cell::Cell, time::Duration};

pub mod common;

#[test]
fn wakes_waiters() {
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.pong()?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok::<_, held::Error>(())
        },
        |server| {
            let config = session::BASE.build().expect("Redis configuration");
            let prepared = topology::Prepared::try_new(
                config, server.addr(), Plan::new(),
            ).expect("Redis topology").into_parts();
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            ().run(
                prepared.0,
                (),
                prepared.1,
                &mut reports,
                |node, _, core| {
                    let client::Node { config, set, plan, init } = node;
                    let mut parser = storage::Storage::default();
                    let root = cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                        .map_err(manifold::BuildError::Factory)?;
                    let root = pin!(root);
                    let root = root.as_ref().get_ref();
                    let host = root
                        .try_bind::<Bundle<Tcp, Identity, Throughput>, _, _, _>(&config, init, plan, set, &mut core.driver())
                        .map_err(manifold::BuildError::Create)?;
                    Ok::<_, manifold::BuildError<plan::Error>>({
                        let timer = core.driver().driver_ref().timer();
                        Session::run_for(core, host, GUARD, |runtime| {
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
                |entry| {
                    entry
                        .expect("native runtime")
                        .expect("Redis build")
                        .expect("Redis session")
                },
            );
            assert!(reports.events().expect("reclamation events").is_empty());
            server.finish().expect("Redis peer").expect("Redis PING exchange");
        },
    ).expect("Redis peer");
}
