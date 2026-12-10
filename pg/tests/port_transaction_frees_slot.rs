use cartel_pg::api::Client;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::schema::TypedQuery as _;
use dope::core::Backend;
use dope::core::Errno;
use dope::core::executor::task::PollFn;
use dope_test::harness::peer;
use std::{pin::pin, task::Poll, time::Duration};

use cartel_pg::{
    port,
    port::{
        config,
        ready::{LeastLoad, Policy, RoundRobin},
    },
    reply,
    sql::FinishError,
};
use common::{
    port::*,
    postgres::{Error, accept::Listener, retire, startup::Stream},
    topology,
    wire::checked::{Database, TextQuery},
};
use dope::core::executor::task::Task;
use dope::manifold::timing::Throughput;
use dope_test::fibers;
use o3::base::time::Positive;

pub mod common;

#[test]
fn isolates_open_stream() -> Result<(), topology::Failure> {
    fn run<P: Policy>() -> Result<(), topology::Failure> {
        peer::AcceptScript::with(Database::streamed, |server| {
            let plan = port::Port::<(Database, P)>::plan(
                Queries::try_config().expect("database config"),
                config::Config::new(Queries::CAPACITY).expect("two in-flight replies"),
            );
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                runtime
                    .drive((), dope_fiber::fiber!('_ => async move {
                        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                        ::core::assert!(
                            fibers::TEST.poll_once(stream.next()).await.is_none()
                        );
                        let tx = client.begin().await.expect("independent transaction");
                        let error = stream.next().await.err().expect("stream error");
                        ::core::assert!(tx.rollback().await.is_ok());
                        let fields = error.as_server().expect("retained stream error").primary();
                        ::core::assert_eq!((fields.code.as_str(), fields.message), ("23505", "duplicate"));
                    }))
                    .expect("stream and transaction driver");
            })?;
            server.finish()??;
            Ok(())
})
        .expect("spawn transaction peer")
    }
    run::<RoundRobin>()?;
    run::<LeastLoad>()
}

#[test]
fn isolates_throttled_query() -> Result<(), topology::Failure> {
    peer::AcceptScript::with(Database::throttled, |server| {
        let mut capacity = Queries::CAPACITY;
        capacity.inflight = 1;
        capacity.requests.frames = 3;
        capacity.admission_waiters = 1;
        let plan = try_plan::<Empty>(capacity).expect("single reply");
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
            let mut first = pin!(Task::new(client.command("SELECT 1")));
            let mut waiting = pin!(Task::new(client.command("SELECT 2")));
            runtime
                .drive(
                    (),
                    dope_fiber::fiber!('_ => async move {
                        ::core::assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());
                        ::core::assert!(fibers::TEST.poll_once(waiting.as_mut()).await.is_none());
                        ::core::assert!(matches!(first.as_mut().await, Ok(())));
                        let tx = client.begin().await.expect("exclusive transaction");
                        ::core::assert!(matches!(
                            waiting.as_mut().await,
                            Err(reply::Error::Driver(cartel_pg::Error::Backpressure { cap, .. }))
                                if cap.get() == capacity.inflight
                        ));
                        ::core::assert!(matches!(tx.commit().await, Ok(())));
                        ::core::assert!(matches!(client.command("SELECT 1").await, Ok(())));
                    }),
                )
                .expect("throttled transaction driver");
        })?;
        server.finish()??;
        Ok(())
    })
    .expect("spawn transaction peer")
}

#[test]
fn pinned_queries_wait() -> Result<(), topology::Failure> {
    use dope::core::dope_sys::io::poll::{Entry, Poll as _};
    use dope::core::executor::task::Join;
    use std::os::fd::AsFd as _;

    peer::AcceptScript::with(
        |listener| {
            let sockets = [(); 2].map(|()| listener.try_start(None, None).expect("startup"));
            let mut entries = sockets
                .each_ref()
                .map(|socket| Entry::readable(socket.as_fd()));
            let events =
                Backend::wait::<_, Errno>(&mut entries, 1_000).expect("transaction readiness");
            let lane = events
                .entries()
                .iter()
                .position(|entry| entry.is_readable())
                .expect("transaction request");
            let socket = &sockets[lane];
            for response in [
                retire::BEGUN,
                retire::TRANSACTION_SELECT,
                retire::TRANSACTION_SELECT,
                retire::COMMITTED,
            ] {
                socket.sync(response)?;
            }
            for socket in &sockets {
                socket.read_closed()?;
            }
            Ok::<_, Error>(())
        },
        |server| {
            let mut capacity = Queries::CAPACITY;
            capacity.connections = 2;
            let plan = try_plan::<Empty>(capacity).expect("one request slot per lane");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                runtime
                    .drive(
                        (),
                        dope_fiber::fiber!('_ => async move {
                        let tx = client.begin().await.expect("transaction");
                        let (first, second) = Join::new(
                        Client::from(&tx).command("SELECT 1"),
                        Client::from(&tx).command("SELECT 1"),
                        ).await;
                        assert!(first.is_ok() && second.is_ok());
                        assert!(tx.commit().await.is_ok());
                        }),
                    )
                    .expect("pipelined transaction driver");
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("spawn transaction peer")
}

#[test]
fn rejects_stale_guard() -> Result<(), topology::Failure> {
    for (invalid, external) in [(false, false), (true, false), (false, true)] {
        peer::AcceptScript::with(
            move |listener| Database::ended(listener, invalid, external),
            |server| {
                let plan = try_plan::<Empty>(Queries::CAPACITY).expect("two in-flight replies");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let exchange = dope_fiber::fiber!('_ => async move {
                        let sql = if external { "BEGIN" } else { "SELECT 1" };
                        assert!(fibers::TEST.poll_once(client.command(sql)).await.is_none());
                        let started = client.begin().await;
                        let stale = if invalid || external {
                            assert!(matches!(started, Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionLease
                            )))));
                            None
                        } else {
                            let tx = started.expect("pipelined transaction");
                            assert!(matches!(Client::from(&tx).command("ROLLBACK").await,
                                Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                    cartel_pg::protocol::Reason::TransactionLease
                                )))
                            ));
                            assert!(matches!(Client::from(&tx).command("SELECT 1").await, Err(reply::Error::Pinned(_))));
                            Some(tx)
                        };
                        client.command("SELECT 1").await.expect("command with stale guard");
                        drop(stale);
                        client.command("SELECT 1").await.expect("command after releasing guard");
                    });
                    runtime.drive((), exchange).expect("stale guard driver");
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("spawn transaction peer")?;
    }
    Ok(())
}

#[test]
fn keeps_finalizer_error() -> Result<(), topology::Failure> {
    for rejected in [false, true] {
        peer::AcceptScript::with(
            move |listener| Database::unfinished(listener, rejected),
            |server| {
                let plan = try_plan::<Empty>(Queries::CAPACITY).expect("transaction capacity");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    let exchange = dope_fiber::fiber!('_ => async move {
                        let tx = client.begin().await.expect("transaction");
                        let error = tx.commit().await.err().expect("failed commit");
                        if rejected {
                            let fields = error.as_server().expect("original server error").primary();
                            assert_eq!((fields.code.as_str(), fields.message), ("23505", "duplicate"));
                        } else {
                            assert!(matches!(error, reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionOpen
                            ))));
                        }
                        client.command("SELECT 1").await.expect("command after failed commit");
                    });
                    runtime.drive((), exchange).expect("failed commit driver");
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("spawn transaction peer")?;
    }
    Ok(())
}

#[test]
fn finalizer_keeps_error() -> Result<(), topology::Failure> {
    for reject in [false, true] {
        peer::AcceptScript::with(
            |listener| listener.finalizer(),
            |server| {
                let mut capacity = Queries::CAPACITY;
                capacity.inflight = 1;
                let config: config::Config =
                    config::Config::with_window(capacity, Positive::from_millis::<100>())
                        .expect("finalizer deadline");
                let plan = port::Port::<Empty>::plan(
                    Queries::try_config().expect("database config"),
                    config,
                );
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let tx = runtime
                        .drive((), client.begin())
                        .expect("begin driver")
                        .expect("transaction");
                    let cause = String::from("operation rejected");
                    let cause = cause.as_str();
                    let outcome = if reject { Err(cause) } else { Ok(()) };
                    let mut finish = pin!(Task::new(tx.finish(outcome)));
                    let exchange = dope_fiber::fiber!('_ => async move {
                        assert!(fibers::TEST.poll_once(finish.as_mut()).await.is_none());
                        let marker = client.next().await.expect("finalizer error marker");
                        assert_eq!(marker.channel(), "finalizer");
                        assert!(fibers::TEST.poll_once(finish.as_mut()).await.is_none(),
                            "the received finalizer error still awaits ReadyForQuery");
                        let error = match (reject, finish.as_mut().await) {
                            (false, Err(FinishError::Commit(error))) => Some(error),
                            (true, Err(FinishError::Rollback { operation, rollback })) => {
                                assert_eq!(operation, cause);
                                Some(rollback)
                            }
                            _ => None,
                        }.expect("matching finalizer failure");
                        let fields = error.as_server().expect("retained server error").primary();
                        let expected = ("23505", "finish rejected");
                        assert_eq!((fields.code.as_str(), fields.message), expected);
                        client.command("SELECT 1").await.expect("command after failed finalizer");
                        assert_eq!((fields.code.as_str(), fields.message), expected);
                    });
                    runtime.drive((), exchange).expect("finalizer driver");
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("finalizer listener")?;
    }
    Ok(())
}

#[test]
fn keeps_next_transaction() -> Result<(), topology::Failure> {
    peer::AcceptScript::with(Database::throttled, |server| {
        let config: config::Config =
            config::Config::with_window(Queries::CAPACITY, Positive::from_millis::<100>())
                .expect("response deadline");
        let plan =
            port::Port::<Empty>::plan(Queries::try_config().expect("database config"), config);
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
            let mut old = pin!(Task::new(client.command("SELECT 1")));
            assert!(
                runtime
                    .drive((), fibers::TEST.poll_once(old.as_mut()))
                    .expect("query admission driver")
                    .is_none()
            );
            let next = runtime
                .drive((), client.begin())
                .expect("begin driver")
                .expect("transaction after old ReadyForQuery");
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(150))
                .expect("old response deadline");
            assert!(matches!(
                runtime.drive((), old.as_mut()),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                    if timeout.phase() == cartel_pg::RequestPhase::Response
            ));
            assert!(
                matches!(runtime.drive((), next.commit()), Ok(Ok(()))),
                "the completed old query must not close the next transaction"
            );
            assert!(matches!(
                runtime.drive((), client.command("SELECT 1")),
                Ok(Ok(()))
            ));
        })?;
        server.finish()??;
        Ok(())
    })
    .expect("spawn transaction peer")
}

#[test]
fn retains_next_owner() -> Result<(), topology::Failure> {
    peer::AcceptScript::with(
        |listener| {
            let socket = listener.try_start(Some(Duration::from_secs(1)), None)?;
            for response in [
                retire::BEGUN,
                retire::COMMITTED,
                retire::BEGUN,
                retire::TRANSACTION_SELECT,
                retire::COMMITTED,
            ] {
                socket.sync(response)?;
            }
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Empty>(Queries::CAPACITY)
                .expect("two in-flight replies on one connection");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let next = {
                    let tx = runtime
                        .drive((), client.begin())
                        .expect("begin driver")
                        .expect("first transaction");
                    let mut old = pin!(Task::new(tx.commit()));
                    assert!(
                        runtime
                            .drive((), fibers::TEST.poll_once(old.as_mut()))
                            .expect("finalizer admission driver")
                            .is_none()
                    );
                    runtime
                        .drive((), client.begin())
                        .expect("next begin driver")
                        .expect("next transaction after ReadyForQuery")
                };
                let result = runtime
                    .drive((), Client::from(&next).command("SELECT 1"))
                    .expect("query driver");
                assert!(
                    result.is_ok(),
                    "late finalizer closed the new transaction: {:?}",
                    result.as_ref().err().map(Reply::from)
                );
                let _frames = [(); Queries::CAPACITY.requests.frames].map(|()| {
                    runtime
                        .drive((), client.acquire())
                        .expect("frame driver")
                        .expect("request frame")
                });
                let result = runtime.drive((), next.commit()).expect("commit driver");
                assert!(
                    result.is_ok(),
                    "new transaction commit: {:?}",
                    result.as_ref().err().map(Reply::from)
                );
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("finalizer listener")
}

#[test]
fn transaction_frees_slot() -> Result<(), topology::Failure> {
    use common::postgres::startup::{self, Request};
    use dope::core::driver::route::table::conn::Capacity;
    use dope::core::executor::task::Join;

    for failed in [false, true] {
        let config = config::Config::with_window(
            config::Capacities {
                connections: 2,
                ..Queries::CAPACITY
            },
            Positive::from_millis::<100>(),
        )
        .expect("valid pg configuration");
        let plan = port::Port::<port::Configured<(Empty, LeastLoad)>>::plan(
            Queries::try_config().expect("database config"),
            config,
        );
        let peer = topology::Peer::try_bind(Capacity::fixed::<2>()).expect("peer listener");
        peer.try_run(plan, Duration::from_millis(1_024), |runtime| {
            let peer = runtime.inspect().listener().handle();
            let client = runtime.client(topology::App::connector);
            let mut io = fibers::TEST
                .try_run(runtime, Request::try_accept(peer, startup::IDLE))
                .expect("startup driver").ok().expect("peer handshake");
            fibers::TEST
                .try_run(
                    runtime,
                    PollFn::new(|context| {
                        if client.live_count() != 0 {
                            Poll::Ready(())
                        } else {
                            context.wake();
                            Poll::Pending
                        }
                    }),
                )
                .expect("first PostgreSQL connection ready");
            assert!(
                matches!(
                    runtime.drive((), fibers::TEST.poll_once(client.command("SELECT 1"),)),
                    Ok(None)
                ),
                "request completed before it could be detached"
            );
            assert!(
                matches!(
                    runtime.drive((), client.begin()),
                    Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                        if timeout.phase() == cartel_pg::RequestPhase::Admission
                ),
                "tx admission must time out"
            );
            fibers::TEST
                .try_run(runtime, Request::Sync.try_read(&mut io))
                .expect("detached request driver")
                .expect("detached request");
            let mut waiting = pin!(Task::new(client.command("SELECT 2")));
            assert!(matches!(
                runtime.drive((), fibers::TEST.poll_once(waiting.as_mut())),
                Ok(None)
            ));
            let exchange = dope_fiber::fiber!('_ => async move {
                let mut second = Request::try_accept(peer, startup::IDLE).await.ok().expect("second handshake");
                assert!(Request::Sync.try_reply(&mut second, Database::DETACHED_RESPONSES[0]).await.is_ok());
                second
            });
            let (result, mut second) = fibers::TEST
                .try_run(runtime, Join::new(waiting.as_mut(), exchange))
                .expect("new peer admission driver");
            assert!(
                result.is_ok(),
                "new peer must wake and admit the waiting query"
            );
            let mut held = pin!(Task::new(client.command("SELECT 3")));
            assert!(matches!(
                runtime.drive((), fibers::TEST.poll_once(held.as_mut())),
                Ok(None)
            ));
            fibers::TEST
                .try_run(runtime, Request::Sync.try_read(&mut second))
                .expect("retained request driver")
                .expect("retained request");
            let fence = b"A\0\0\0\x0c\0\0\0\x01a\0f\0";
            for (peer, response) in [
                (&mut io, Database::DETACHED_RESPONSES[usize::from(failed)]),
                (&mut second, Database::DETACHED_RESPONSES[0]),
            ] {
                for packet in [response, fence] {
                    let sent = fibers::TEST.try_run(runtime, peer.write_all(packet));
                    assert!(
                        matches!(sent, Ok(Ok(()))),
                        "server response or notification"
                    );
                }
                assert!(matches!(runtime.drive((), client.next()), Ok(Ok(_))));
            }
            let exchange = Request::Sync.try_reply(&mut io, retire::BEGUN);
            let (result, sent) = fibers::TEST
                .try_run(runtime, Join::new(client.begin(), exchange))
                .expect("least-inflight transaction driver");
            assert!(sent.is_ok());
            let tx = result.expect("skip the retained completed response");
            let exchange = Request::Sync.try_reply(&mut io, retire::COMMITTED);
            let (result, sent) = fibers::TEST
                .try_run(runtime, Join::new(tx.commit(), exchange))
                .expect("least-inflight commit driver");
            assert!(result.is_ok() && sent.is_ok());
            let exchange = Request::Sync.try_reply(&mut io, Database::DETACHED_RESPONSES[0]);
            let (result, sent) = fibers::TEST
                .try_run(runtime, Join::new(client.command("SELECT 1"), exchange))
                .expect("reused SELECT driver");
            assert!(
                matches!((result, sent), (Ok(()), Ok(()))),
                "same connection generation remained reusable"
            );
        })?;
    }
    Ok(())
}
