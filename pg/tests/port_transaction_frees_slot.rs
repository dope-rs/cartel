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
    postgres::{Frame, accept::Listener, read_empty, retire, startup::Stream},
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
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("database config"),
                config::Config::<P>::new(Queries::CAPACITY).expect("two in-flight replies"),
            );
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = runtime.root_client();
                assert!(matches!(
                    runtime.drive(client.wait_ready()),
                    Ok(Ok(()))
                ));
                runtime
                    .drive(dope_fiber::fiber!('_ => async move {
                        let mut stream = TextQuery::stream(client, ());
                        ::core::assert!(
                            fibers::TEST.poll_once(stream.next()).await.is_none()
                        );
                        let tx = client.begin().await.ok().expect("independent transaction");
                        let error = stream.next().await.err().expect("stream error");
                        ::core::assert!(tx.rollback().await.is_ok());
                        let fields = error.as_server().expect("retained stream error").fields();
                        ::core::assert_eq!((fields.code().as_str(), fields.message()), ("23505", "duplicate"));
                    }))
                    .expect("stream and transaction driver");
            })?;
            assert!(matches!(server.finish(), Ok(Ok(()))), "stream transaction peer");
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
        let plan = try_plan::<Queries>(capacity).expect("single reply");
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = runtime.root_client();
            assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
            let mut first = pin!(Task::new(client.command("SELECT 1")));
            let mut waiting = pin!(Task::new(client.command("SELECT 2")));
            runtime
                .drive(dope_fiber::fiber!('_ => async move {
                    ::core::assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());
                    ::core::assert!(fibers::TEST.poll_once(waiting.as_mut()).await.is_none());
                    ::core::assert!(matches!(first.as_mut().await, Ok(())));
                    let tx = client.begin().await
                        .ok().expect("exclusive transaction");
                    ::core::assert!(matches!(
                        waiting.as_mut().await,
                        Err(reply::Error::Driver(cartel_pg::Error::Backpressure { cap, .. }))
                            if cap.get() == capacity.inflight
                    ));
                    ::core::assert!(matches!(tx.commit().await, Ok(())));
                    ::core::assert!(matches!(client.command("SELECT 1").await, Ok(())));
                }))
                .expect("throttled transaction driver");
        })?;
        assert!(matches!(server.finish(), Ok(Ok(()))), "transaction peer");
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
            let sockets = [(); 2].map(|()| {
                let mut socket = listener.accept().expect("connection");
                socket.try_start(None).expect("startup");
                socket
            });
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
            read_empty(socket, b'S').expect("begin");
            socket.write_all(retire::BEGUN).expect("begin response");
            for _ in 0..2 {
                read_empty(socket, b'S').expect("pipelined request");
                socket
                    .write_all(retire::TRANSACTION_SELECT)
                    .expect("query response");
            }
            read_empty(socket, b'S').expect("commit");
            socket
                .write_all(retire::COMMITTED)
                .expect("commit response");
            for socket in &sockets {
                socket.read_closed().expect("closed");
            }
        },
        |server| {
            let mut capacity = Queries::CAPACITY;
            capacity.connections = 2;
            let plan = try_plan::<Queries>(capacity).expect("one request slot per lane");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = runtime.root_client();
                assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
                runtime
                    .drive(dope_fiber::fiber!('_ => async move {
                    let tx = client.begin().await.ok().expect("transaction");
                    let (first, second) = Join::new(
                    Client::from(&tx).command("SELECT 1"),
                    Client::from(&tx).command("SELECT 1"),
                    ).await;
                    assert!(first.is_ok() && second.is_ok());
                    assert!(tx.commit().await.is_ok());
                    }))
                    .expect("pipelined transaction driver");
            })?;
            server.finish().expect("transaction peer");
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
                let plan = try_plan::<Queries>(Queries::CAPACITY).expect("two in-flight replies");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(fibers::TEST.poll_once(client.command(if external {
                            "BEGIN"
                        } else {
                            "SELECT 1"
                        }))),
                        Ok(None)
                    ));
                    let started = runtime.drive(client.begin()).expect("begin driver");
                    let stale = if invalid || external {
                        assert!(matches!(
                            started,
                            Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionLease
                            )))
                        ));
                        None
                    } else {
                        let tx = started.ok().expect("pipelined transaction");
                        assert!(matches!(
                            runtime.drive(Client::from(&tx).command("ROLLBACK")),
                            Ok(Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionLease
                            ))))
                        ));
                        assert!(matches!(
                            runtime.drive(Client::from(&tx).command("SELECT 1")),
                            Ok(Err(reply::Error::Pinned(_)))
                        ));
                        Some(tx)
                    };
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 1")),
                        Ok(Ok(()))
                    ));
                    drop(stale);
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 1")),
                        Ok(Ok(()))
                    ));
                })?;
                assert!(matches!(server.finish(), Ok(Ok(()))), "transaction peer");
                Ok(())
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
                let plan = try_plan::<Queries>(Queries::CAPACITY).expect("transaction capacity");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    let tx = runtime
                        .drive(client.begin())
                        .expect("begin driver")
                        .ok()
                        .expect("transaction");
                    let result = runtime.drive(tx.commit()).expect("commit driver");
                    if rejected {
                        let fields = result
                            .as_ref()
                            .err()
                            .and_then(reply::Error::as_server)
                            .expect("original server error")
                            .fields();
                        assert_eq!(
                            (fields.code().as_str(), fields.message()),
                            ("23505", "duplicate")
                        );
                    } else {
                        assert!(matches!(
                            result,
                            Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionOpen
                            )))
                        ));
                    }
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 1")),
                        Ok(Ok(()))
                    ));
                })?;
                assert!(matches!(server.finish(), Ok(Ok(()))), "transaction peer");
                Ok(())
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
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    config,
                );
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive(client.wait_ready())
                        .expect("ready driver")
                        .ok()
                        .expect("PostgreSQL ready");
                    let tx = runtime
                        .drive(client.begin())
                        .expect("begin driver")
                        .ok()
                        .expect("transaction");
                    let cause = String::from("operation rejected");
                    let outcome = if reject { Err(cause.as_str()) } else { Ok(()) };
                    let mut finish = pin!(Task::new(tx.finish(outcome)));
                    assert!(
                        runtime
                            .drive(fibers::TEST.poll_once(finish.as_mut()))
                            .expect("finalizer admission driver")
                            .is_none()
                    );
                    let marker = runtime
                        .drive(client.next())
                        .expect("notification driver")
                        .ok()
                        .expect("finalizer error marker");
                    assert_eq!(marker.channel(), "finalizer");
                    assert!(
                        runtime
                            .drive(fibers::TEST.poll_once(finish.as_mut()))
                            .expect("settlement driver")
                            .is_none(),
                        "the received finalizer error still awaits ReadyForQuery"
                    );
                    let result = runtime.drive(finish.as_mut()).expect("finalizer driver");
                    let error = match (reject, result) {
                        (false, Err(FinishError::Commit(error))) => Some(error),
                        (
                            true,
                            Err(FinishError::Rollback {
                                operation: prior,
                                rollback,
                            }),
                        ) => {
                            assert_eq!(prior, cause);
                            Some(rollback)
                        }
                        _ => None,
                    }
                    .expect("matching finalizer failure");
                    let fields = error.as_server().expect("retained server error").fields();
                    assert_eq!(
                        (fields.code().as_str(), fields.message()),
                        ("23505", "finish rejected")
                    );
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 1")),
                        Ok(Ok(()))
                    ));
                    let fields = error
                        .as_server()
                        .expect("error survives reconnect")
                        .fields();
                    assert_eq!(
                        (fields.code().as_str(), fields.message()),
                        ("23505", "finish rejected")
                    );
                })?;
                server
                    .finish()
                    .expect("finalizer peer")
                    .expect("finalizer protocol");
                Ok(())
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
            port::Port::<Queries>::plan(Queries::try_config().expect("database config"), config);
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = runtime.root_client();
            assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
            let mut old = pin!(Task::new(client.command("SELECT 1")));
            assert!(
                runtime
                    .drive(fibers::TEST.poll_once(old.as_mut()))
                    .expect("query admission driver")
                    .is_none()
            );
            let next = runtime
                .drive(client.begin())
                .expect("begin driver")
                .ok()
                .expect("transaction after old ReadyForQuery");
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(150))
                .expect("old response deadline");
            assert!(matches!(
                runtime.drive(old.as_mut()),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                    if timeout.phase() == cartel_pg::RequestPhase::Response
            ));
            assert!(
                matches!(runtime.drive(next.commit()), Ok(Ok(()))),
                "the completed old query must not close the next transaction"
            );
            assert!(matches!(
                runtime.drive(client.command("SELECT 1")),
                Ok(Ok(()))
            ));
        })?;
        assert!(matches!(server.finish(), Ok(Ok(()))), "transaction peer");
        Ok(())
    })
    .expect("spawn transaction peer")
}

#[test]
fn retains_next_owner() -> Result<(), topology::Failure> {
    peer::AcceptScript::with(
        |listener| {
            let mut socket = listener.accept_in(Some(Duration::from_secs(1)))?;
            socket.try_start(None)?;
            for (command, ready) in [
                (b"BEGIN\0".as_slice(), b"T"),
                (b"COMMIT\0", b"I"),
                (b"BEGIN\0", b"T"),
                (b"SELECT 1\0", b"T"),
                (b"COMMIT\0", b"I"),
            ] {
                read_empty(&socket, b'S')?;
                socket.write_all(&Frame::new(b'C', command).encode())?;
                socket.write_all(&Frame::new(b'Z', ready).encode())?;
            }
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Queries>(Queries::CAPACITY)
                .expect("two in-flight replies on one connection");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = runtime.root_client();
                assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
                let next = {
                    let tx = runtime
                        .drive(client.begin())
                        .expect("begin driver")
                        .ok()
                        .expect("first transaction");
                    let mut old = pin!(Task::new(tx.commit()));
                    assert!(
                        runtime
                            .drive(fibers::TEST.poll_once(old.as_mut()))
                            .expect("finalizer admission driver")
                            .is_none()
                    );
                    runtime
                        .drive(client.begin())
                        .expect("next begin driver")
                        .ok()
                        .expect("next transaction after ReadyForQuery")
                };
                let result = runtime
                    .drive(Client::from(&next).command("SELECT 1"))
                    .expect("query driver");
                assert!(
                    result.is_ok(),
                    "late finalizer closed the new transaction: {:?}",
                    result.as_ref().err().map(Reply::from)
                );
                let _frames = [(); Queries::CAPACITY.requests.frames].map(|()| {
                    runtime
                        .drive(client.acquire())
                        .expect("frame driver")
                        .ok()
                        .expect("request frame")
                });
                let result = runtime.drive(next.commit()).expect("commit driver");
                assert!(
                    result.is_ok(),
                    "new transaction commit: {:?}",
                    result.as_ref().err().map(Reply::from)
                );
            })?;
            server
                .finish()
                .expect("finalizer peer")
                .expect("finalizer protocol");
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
        let config = config::Config::<LeastLoad>::with_window(
            config::Capacities {
                connections: 2,
                ..Queries::CAPACITY
            },
            Positive::from_millis::<100>(),
        )
        .expect("valid pg configuration");
        let plan =
            port::Port::<Queries>::plan(Queries::try_config().expect("database config"), config);
        let peer = topology::Peer::try_bind(Capacity::fixed::<2>()).expect("peer listener");
        peer.try_run(plan, Duration::from_millis(1_024), |runtime| {
            let peer = runtime.inspect().listener().handle();
            let client = runtime.client(topology::App::connector);
            let mut io = fibers::TEST
                .try_run(
                    runtime,
                    dope_fiber::fiber!('_ => async move {
                        let mut io = peer.accept().await.ok().expect("peer connection");
                        Request::Startup.try_read(&mut io).await.expect("startup packet");
                        assert!(io.write_all(startup::AUTHENTICATED).await.is_ok());
                        Request::Sync.try_read(&mut io).await.expect("extended query Sync");
                        assert!(io.write_all(startup::IDLE).await.is_ok());
                        io
                    }),
                )
                .expect("startup driver");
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
                    runtime.drive(fibers::TEST.poll_once(client.command("SELECT 1"),)),
                    Ok(None)
                ),
                "request completed before it could be detached"
            );
            assert!(
                matches!(
                    runtime.drive(client.begin()),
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
                runtime.drive(fibers::TEST.poll_once(waiting.as_mut())),
                Ok(None)
            ));
            let exchange = dope_fiber::fiber!('_ => async move {
                let mut second = peer.accept().await.ok().expect("second connection");
                Request::Startup.try_read(&mut second).await.expect("startup packet");
                assert!(second.write_all(startup::AUTHENTICATED).await.is_ok());
                Request::Sync.try_read(&mut second).await.expect("extended query Sync");
                assert!(second.write_all(startup::IDLE).await.is_ok());
                Request::Sync.try_read(&mut second).await.expect("extended query Sync");
                assert!(second.write_all(Database::DETACHED_RESPONSES[0]).await.is_ok());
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
                runtime.drive(fibers::TEST.poll_once(held.as_mut())),
                Ok(None)
            ));
            fibers::TEST
                .try_run(runtime, Request::Sync.try_read(&mut second))
                .expect("retained request driver")
                .expect("retained request");
            let fence = b"A\0\0\0\x0c\0\0\0\x01a\0f\0";
            assert!(
                matches!(
                    fibers::TEST.try_run(
                        runtime,
                        io.write_all(Database::DETACHED_RESPONSES[usize::from(failed)])
                    ),
                    Ok(Ok(()))
                ),
                "server must send detached response"
            );
            assert!(matches!(
                fibers::TEST.try_run(runtime, io.write_all(fence)),
                Ok(Ok(()))
            ));
            assert!(matches!(runtime.drive(client.next()), Ok(Ok(_))));
            assert!(matches!(
                fibers::TEST.try_run(runtime, second.write_all(Database::DETACHED_RESPONSES[0])),
                Ok(Ok(()))
            ));
            assert!(matches!(
                fibers::TEST.try_run(runtime, second.write_all(fence)),
                Ok(Ok(()))
            ));
            assert!(matches!(runtime.drive(client.next()), Ok(Ok(_))));
            let peer = &mut io;
            let exchange = dope_fiber::fiber!('_ => async move {
                Request::Sync.try_read(peer).await.expect("extended query Sync");
                assert!(peer.write_all(retire::BEGUN).await.is_ok());
            });
            let (result, ()) = fibers::TEST
                .try_run(runtime, Join::new(client.begin(), exchange))
                .expect("least-inflight transaction driver");
            let tx = result.ok().expect("skip the retained completed response");
            let peer = &mut io;
            let exchange = dope_fiber::fiber!('_ => async move {
                Request::Sync.try_read(peer).await.expect("extended query Sync");
                assert!(peer.write_all(retire::COMMITTED).await.is_ok());
            });
            let (result, ()) = fibers::TEST
                .try_run(runtime, Join::new(tx.commit(), exchange))
                .expect("least-inflight commit driver");
            assert!(result.is_ok());
            let peer = &mut io;
            let exchange = dope_fiber::fiber!('_ => async move {
                Request::Sync.try_read(peer).await.expect("extended query Sync");
                assert!(peer.write_all(Database::DETACHED_RESPONSES[0]).await.is_ok());
            });
            let (result, ()) = fibers::TEST
                .try_run(runtime, Join::new(client.command("SELECT 1"), exchange))
                .expect("reused SELECT driver");
            assert!(
                matches!(result, Ok(())),
                "same connection generation remained reusable"
            );
        })?;
    }
    Ok(())
}
