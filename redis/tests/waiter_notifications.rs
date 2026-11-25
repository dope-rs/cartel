use cartel_redis::{
    api::{Client as _, Connection as _},
    client::settings::init::Plan,
};
use common::{counted::Counted, session, topology};
use dope::{
    core::driver::{ route::Id},
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
    manifold::network::wire::Identity,
    runtime::executor::session::Completion,
};
use dope_fiber::{abi::Join, task::time::sleep::Sleep};
use dope_test::{
    fibers,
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
            dope_test::scope::Driver::new(prepared.0).run(
                (), dope_test::scope::Run::new(|_, mut stage| {
                    let node = prepared.1;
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
                            let mut held = fibers::TEST.try_run(&mut runtime, redis.connection())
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
                                assert!(held.ping().await.is_ok());
                                Sleep::new(timer, Duration::from_millis(20)).expect("settle timer").await;
                                let before = observed.each_ref().map(Cell::get);
                                Sleep::new(timer, Duration::from_millis(20)).expect("observe timer").await;
                                for (polls, before) in observed.iter().zip(before) {
                                    assert!(polls.get() <= before + 2, "blocked waiter kept polling");
                                }
                                drop(held);
                            });
                            fibers::TEST.try_run(&mut runtime, Join::new(Join::new(first, second), release))
                                .expect("wake after connection release");
                        })
                    })
                }),
                |event| reports.push(event),
                |result| assert!(matches!(result, Ok(Ok(Ok(()))))),
            );
            assert!(reports.events().expect("reclamation events").is_empty());
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("Redis peer");
}
