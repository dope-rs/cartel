use std::cell::Cell;
use std::{
    net::{SocketAddr, TcpListener},
    pin::pin,
    task::Poll,
    time::Duration,
};

use cartel_pg::{api, port, port::config, reply};
use common::{
    port::*,
    postgres::{SELECT_ONE_IDLE, startup::Stream as _},
    topology,
    wire::checked::{Bindings, CountedBind, Database, MixedRow},
};
use dope::core::executor::task::{PollFn, Task, wait};
use dope::manifold::timing::Throughput;
use dope_test::{fibers, harness::peer::TcpScript};
use o3::base::time::Positive;

pub mod common;

#[test]
fn startup_at_capacity() -> Result<(), topology::Failure> {
    TcpScript::with(
        |peer| {
            peer.prepare()?;
            Database::start(peer)?;
            for &tag in b"PBB" {
                drop(peer.tagged(tag)?);
                peer.recover()?;
            }
            peer.read_closed()
        },
        |server| {
            let plan = try_plan::<Database>(Database::CAPACITY).expect("single request frame");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = runtime.root_client();
                let startup = client.command("SELECT 1");
                let queries = dope_fiber::fiber!('_ => async move {
                    startup.await.as_ref().map_err(Reply::from).expect("startup");
                    let mut replies = MixedRow::all_rows_each(client, &[(); 3]).await;
                    let busy = replies.next_back().expect("last reply").err().expect("admission failure");
                    assert!(matches!(busy.try_own(), Err((reply::Error::Admission {
                        error: wait::Error::QueueFull { capacity, .. }, ..
                    }, reply::owned::Cause::Bound)) if capacity.get() == 1));
                    assert!(replies.map(|item| item.is_ok_and(|rows| rows.is_empty())).eq([true; 2]));
                });
                fibers::TEST.try_run(runtime, queries).expect("admission");
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("PG peer")
}

#[test]
fn completion_wakes_one() -> Result<(), topology::Failure> {
    TcpScript::with(
        |peer| {
            peer.prepare()?;
            Database::start(peer)?;
            for _ in 0..3 {
                while peer.frame()?.0 != b'S' {}
                peer.write_all(&SELECT_ONE_IDLE)?;
            }
            peer.read_closed()
        },
        |server| {
            let capacity = config::Capacities {
                requests: config::Request {
                    frames: 3,
                    ..Queries::ONE_INFLIGHT.requests
                },
                ..Queries::ONE_INFLIGHT
            };
            let plan = try_plan::<Database>(capacity).expect("three frames, one in flight");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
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
        },
    )
    .expect("PG peer")
}

#[test]
fn batch_waiter_capacity() -> Result<(), topology::Failure> {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let capacity = config::Capacities {
        admission_waiters: 1,
        ..Queries::CAPACITY
    };
    let config = <config::Config>::with_window(capacity, Positive::from_millis::<100>())
        .expect("request window");
    let plan = port::Port::<Database>::plan(Queries::try_config().expect("database"), config);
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
            assert!(
                matches!(results.next(), Some(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(elapsed))))
            if elapsed.phase() == cartel_pg::RequestPhase::Admission)
            );
            assert!(matches!(
                results.next(),
                Some(Err(reply::Error::Wait(wait::Error::QueueFull { capacity, .. }))) if capacity.get() == 1
            ));
        },
    )
}

#[test]
fn admission_uses_window() -> Result<(), topology::Failure> {
    use cartel_pg::{schema::TypedQuery as _, sql::Cursor as _};

    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let config =
        <config::Config>::with_window(Queries::ONE_INFLIGHT, Positive::from_millis::<250>())
            .expect("valid pg configuration");
    {
        let plan =
            port::Port::<Bindings>::plan(Queries::try_config().expect("database config"), config);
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
                .expect("released frame wakes acquisition");
            let calls = Cell::new(0);
            let params = (&calls, &calls);
            let lease = client.acquire();
            let mut rows = pin!(Task::new(dope_fiber::fiber!('_ => async move {
                CountedBind::run::<_, _, _, _, _, api::ExtractAll<_>, (), _>(lease.await?, params).await
            })));
            assert!(
                runtime
                    .drive((), fibers::TEST.poll_once(rows.as_mut()))
                    .expect("exhausted frame")
                    .is_none()
            );
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(300))
                .expect("original deadline fires");
            let mut query = pin!(Task::new(acquired.command("SELECT 1")));
            let command = runtime
                .drive((), fibers::TEST.poll_once(query.as_mut()))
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
            let acquired = runtime
                .drive((), client.acquire())
                .expect("frame drive")
                .expect("request frame");
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(300))
                .expect("failed request deadline fires");
            assert!(matches!(
                runtime.drive((), acquired.command("SELECT\0")),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::Request(
                    cartel_pg::protocol::encode::Error::StatementSqlNul { position: 6 }
                ))))
            ));
        })?;
    }
    Ok(())
}
