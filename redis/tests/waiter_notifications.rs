use crate::common::{Counted, Probe as _};
use common::session::held::{self, Socket as _};
use common::{session, topology};
use dope_fiber::task::{Join, time::sleep::Sleep};
use dope_test::{
    harness::peer::AcceptScript,
    turn::{self},
};
use std::{cell::Cell, time::Duration};

pub mod common;

#[test]
fn wakes_waiters() -> Result<(), topology::ReplyError<held::Error>> {
    let config = topology::Prepared::config(session::BASE)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.pong()?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok::<_, held::Error>(())
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, timer| {
                let mut held = turn::TEST
                    .try_run(runtime, redis.connection())
                    .expect("acquire runtime")
                    .unwrap_or_else(|e| panic!("held connection: {:?}", e.diagnostic()));
                let polls = [Cell::new(0), Cell::new(0)];
                let [first, second] = polls.each_ref().map(|count| {
                    Counted::new(
                        dope_fiber::fiber!('_ => async move {
                            drop(redis.connection().await
                                .unwrap_or_else(|e| panic!("waiting connection: {:?}", e.diagnostic())));
                        }),
                        count,
                    )
                });
                let observed = &polls;
                let release = dope_fiber::fiber!('_ => async move {
                    topology::Prepared::ok(held.command::<(), _>(&[b"PING"]).await);
                    Sleep::new(timer, Duration::from_millis(20)).expect("settle timer").await;
                    let before = observed.each_ref().map(Cell::get);
                    Sleep::new(timer, Duration::from_millis(20)).expect("observe timer").await;
                    for (polls, before) in observed.iter().zip(before) {
                        assert!(polls.get() <= before + 2, "blocked waiter kept polling");
                    }
                    drop(held);
                });
                turn::TEST
                    .try_run(runtime, Join::new(Join::new(first, second), release))
                    .expect("wake after connection release");
            })
        },
    )?
    .map(|events| events.assert_empty())
}
