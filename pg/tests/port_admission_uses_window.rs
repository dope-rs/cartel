use crate::common::Probe as _;
use dope_fiber::{
    session::Drive as _,
    task::{PollFn, Task, wait},
};
use std::cell::Cell;
use std::{
    net::{SocketAddr, TcpListener},
    pin::pin,
    task::Poll,
    time::Duration,
};

use cartel_pg::{api, port::config, reply};
use common::{
    external::runtime::Operation,
    port::*,
    postgres::startup::Stream as _,
    topology,
    wire::checked::{Bindings, CountedBind, Database, MixedRow},
};
use dope::manifold::timing::Throughput;
use dope_test::{harness::peer::TcpScript, turn};
use o3::base::time::Positive;

pub mod common;

#[test]
fn admission_at_capacity() -> Result<(), topology::Failure> {
    let mut queued = Queries::ONE_INFLIGHT;
    queued.requests.frames = 3;
    for (startup, capacity) in [(true, Database::CAPACITY), (false, queued)] {
        TcpScript::with(|peer| {
            peer.prepare()?;
            Database::start(peer)?;
            for &tag in b"PBB" {
                if startup {
                    drop(peer.tagged(tag)?);
                }
                peer.recover()?;
            }
            peer.read_closed()
        }, |server| -> Result<(), topology::Failure> {
            let plan = try_plan::<Database>(capacity).expect("one in flight");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                if startup {
                    let client = runtime.root_client();
                    let command = client.command("SELECT 1");
                    let queries = dope_fiber::fiber!('_ => async move {
                        command.await.as_ref().map_err(Reply::from).expect("startup");
                        let mut replies = MixedRow::all_rows_each(client, &[(); 3]).await;
                        let busy = replies.next_back().expect("last reply").err().expect("admission failure");
                        assert!(matches!(busy.try_own(), Err((reply::Error::Admission {
                            error: wait::Error::QueueFull { capacity, .. }, ..
                        }, reply::owned::Cause::Bound)) if capacity.get() == 1));
                        assert!(replies.map(|item| item.is_ok_and(|rows| rows.is_empty())).eq([true; 2]));
                    });
                    turn::TEST.try_run(runtime, queries).expect("admission");
                    return;
                }
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut commands = [
                    pin!(Task::new(client.command("SELECT 1"))),
                    pin!(Task::new(client.command("SELECT 1"))),
                    pin!(Task::new(client.command("SELECT 1"))),
                ];
                let mut polls = [0_usize; 3];
                let mut done = 0;
                runtime
                    .drive(
                        (),
                        PollFn::new(|context| {
                            for (command, polls) in commands.iter_mut().zip(&mut polls).skip(done) {
                                *polls += 1;
                                match context.poll(command.as_mut()) {
                                    Poll::Ready(reply) => {
                                        assert!(reply.is_ok());
                                        done += 1;
                                    }
                                    Poll::Pending => {}
                                }
                            }
                            if done == 3 {
                                Poll::Ready(())
                            } else {
                                Poll::Pending
                            }
                        }),
                    )
                    .expect("commands");
                assert_eq!(polls, [2, 3, 4]);
            })?;
            server.finish()??;
            Ok(())
        }).expect("PG peer")?;
    }
    Ok(())
}

#[test]
fn batch_waiter_capacity() -> Result<(), topology::Failure> {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let capacity = config::Capacities {
        admission_waiters: 1,
        ..Queries::CAPACITY
    };
    let plan =
        try_window::<Database>(capacity, Positive::from_millis::<100>()).expect("request window");
    topology::try_run(
        plan,
        listener.local_addr().expect("address"),
        (1, 1_024),
        Throughput,
        |runtime| {
            let client: api::Client<'_, '_, '_, _> = runtime.root_client();
            let mut results = runtime
                .drive((), MixedRow::all_rows_each(client, &[(), ()]))
                .expect("batch");
            assert!(matches!(results.next(), Some(Err(reply::Error::Driver(
                cartel_pg::Error::RequestTimeout(elapsed)
            ))) if elapsed.phase() == cartel_pg::RequestPhase::Admission));
            assert!(matches!(results.next(), Some(Err(reply::Error::Wait(
                wait::Error::QueueFull { capacity, .. }
            ))) if capacity.get() == 1));
        },
    )
}

#[test]
fn admission_uses_window() -> Result<(), topology::Failure> {
    use cartel_pg::{schema::TypedQuery as _, sql::Cursor as _};

    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let plan = try_window::<Bindings>(Queries::ONE_INFLIGHT, Positive::from_millis::<250>())
        .expect("valid pg configuration");
    topology::try_run(plan, addr, (1, 1_024), Throughput, |runtime| {
        let client: api::Client<'_, '_, '_, _> = runtime.root_client();

        let mut held = Some(client.command("SELECT 1"));
        let mut waiting = pin!(Task::new(client.acquire()));
        let acquired = runtime
            .drive(
                (),
                PollFn::new(|context| {
                    let poll = context.poll(waiting.as_mut());
                    if held.is_some() {
                        assert!(poll.is_pending());
                        drop(held.take());
                    }
                    poll
                }),
            )
            .expect("frame drive")
            .map_err(Operation::from)
            .expect("released frame wakes acquisition");
        let calls = Cell::new(0);
        let params = (&calls, &calls);
        let lease = client.acquire();
        let mut rows = pin!(Task::new(dope_fiber::fiber!('_ => async move {
            CountedBind::run::<_, _, _, _, _, api::ExtractAll<_>, (), _>(lease.await?, params).await
        })));
        assert_pending(runtime, rows.as_mut());
        turn::TEST
            .try_pause(runtime, Duration::from_millis(300))
            .expect("original deadline fires");
        let mut query = pin!(Task::new(acquired.command("SELECT 1")));
        let command = runtime
            .drive((), turn::TEST.poll_once(query.as_mut()))
            .expect("command driver")
            .expect("elapsed command completes in one poll")
            .err();
        let bound = runtime
            .drive((), rows.as_mut())
            .expect("query driver")
            .err();
        assert_eq!(calls.get(), 0);
        let mut cursor = CountedBind::cursor(client, params);
        let row = runtime
            .drive((), cursor.next())
            .expect("cursor driver")
            .err();
        for failure in [command, bound, row] {
            assert!(
                matches!(failure, Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                    if timeout.phase() == cartel_pg::RequestPhase::Admission
                )
            );
        }
        let acquired = try_drive(runtime, client.acquire()).expect("request frame");
        turn::TEST
            .try_pause(runtime, Duration::from_millis(300))
            .expect("failed request deadline fires");
        assert!(matches!(
            runtime.drive((), acquired.command("SELECT\0")),
            Ok(Err(reply::Error::Driver(cartel_pg::Error::Request(
                cartel_pg::protocol::encode::Error::StatementSqlNul { position: 6 }
            ))))
        ));
    })
}
