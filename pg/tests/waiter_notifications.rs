use crate::common::postgres;
use cartel_pg::port::config;
use common::{
    port::{Empty, Queries, try_plan},
    postgres::{accept::Listener as _, notice, startup::Stream},
    topology,
};
use dope::core::executor::task::{Join, time::sleep::Sleep};
use dope::manifold::timing::Throughput;
use dope_test::{
    fibers::{self, Counted},
    harness::peer::AcceptScript,
};
use std::{cell::Cell, convert::Infallible, time::Duration};

pub mod common;

#[test]
fn finishes_each_wake() {
    AcceptScript::with(
        |peer| {
            let socket = peer.try_start(None, None)?;
            socket.notify_batch(&notice::SEED[..1])?;
            socket.notify_batch(&notice::SEED[1..])?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok::<_, postgres::Error>(())
        },
        |server| {
            let plan = try_plan::<Empty>(config::Capacities {
                admission_waiters: 3,
                notifications: config::Notification { items: 3, ..Queries::REPLY_CAPACITY.notifications },
                ..Queries::REPLY_CAPACITY
            }).expect("PG configuration");
            topology::Scope::<_, Infallible>::default().session::<false, _, _>(
                plan, server.addr(), (1, 1_000), Throughput,
                |runtime, timer| {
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
                    Ok(())
                },
            )
            .map_err(|error| topology::describe("notification waiters", error))
            .expect("PostgreSQL session");
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("PG peer");
}
