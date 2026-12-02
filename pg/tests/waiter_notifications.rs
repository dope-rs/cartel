use cartel_pg::port::{self, config};
use common::{
    port::Queries,
    postgres::{notice, startup::Stream},
    topology,
};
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
use std::{cell::Cell, time::Duration};

pub mod common;

#[test]
fn notification_waiters_finish_each_wake_round() {
    AcceptScript::with(
        |peer| {
            let mut socket = peer.accept()?;
            Stream::try_start(&mut socket, None)?;
            notice::try_batch(&socket, &notice::SEED[..1])?;
            notice::try_batch(&socket, &notice::SEED[1..])?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok::<_, common::postgres::Error>(())
        },
        |server| {
            let capacity = config::Config::new(config::Capacities {
                connections: 1, inflight: 2, admission_waiters: 3,
                requests: config::Request { frames: 2, frame_bytes: 512 },
                responses: config::Response { items: 2, bytes: 2_048, frame_bytes: 1_024 },
                notifications: config::Notification { items: 3, bytes: 128 },
            }).expect("PG configuration");
            let prepared = topology::try_new::<_, Bundle<Tcp, Identity, Throughput>>(
                port::Port::<Queries>::plan(Queries::try_config().expect("PG login"), capacity),
                server.addr(), Duration::from_millis(1), Duration::from_secs(1),
            ).expect("PG topology");
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            let mut report = Completion::new();
            dope::core::driver::life::creation::try_run(
                prepared.0,
                (),
                (),
                |(), _, stage| {
                    let node = prepared.1;
                    let cartel_pg::port::Node { settings, set, plan } = node;
                    let (port, logic, ingress) = settings.prepare(stage.driver())
                        .map_err(dope::manifold::BuildError::Factory)?;
                    let port = std::pin::pin!(port);
                    let port = port.as_ref().get_ref();
                    let host = port
                        .try_bind::<Bundle<Tcp, Identity, Throughput>>(
                            logic, ingress, plan, set, stage.driver(),
                        )
                        .map_err(dope::manifold::BuildError::Create)?;
                    Ok::<_, dope::manifold::BuildError<cartel_pg::port::Build>>({
                        let timer = stage.driver().driver_ref().timer();
                        stage.with_quiesce(&mut report, host, GUARD, |runtime| {
                            let client = runtime.root_client();
                            assert!(matches!(fibers::TEST.try_run(runtime, client.wait_ready()), Ok(Ok(()))));
                            let polls = [Cell::new(0), Cell::new(0), Cell::new(0)];
                            let first = Counted::new(client.next(), &polls[0]);
                            let second = Counted::new(client.next(), &polls[1]);
                            let third = Counted::new(client.next(), &polls[2]);
                            let observed = &polls;
                            let notify = dope_fiber::fiber!('_ => async move {
                                assert!(client.command(notice::COMMAND).await.is_ok());
                                Sleep::new(timer, Duration::from_millis(20)).expect("settle timer").await;
                                let before = observed.each_ref().map(Cell::get);
                                Sleep::new(timer, Duration::from_millis(20)).expect("observe timer").await;
                                for (polls, before) in observed.iter().zip(before) {
                                    assert!(polls.get() <= before + 2, "empty notification waiter kept polling");
                                }
                                assert!(client.command(notice::COMMAND).await.is_ok());
                            });
                            let ((first, second), (third, ())) = fibers::TEST.try_run(
                                runtime, Join::new(Join::new(first, second), Join::new(third, notify)),
                            ).expect("subsequent notifications wake remaining waiters");
                            assert!(first.is_ok() && second.is_ok() && third.is_ok());
                        })
                    })
                },
                &mut reports,
                |result| assert!(matches!(result, Ok(Ok(Ok(()))))),
            );
            assert!(reports.events().expect("reclamation events").is_empty());
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("PG peer");
}
