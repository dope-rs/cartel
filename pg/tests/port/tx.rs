use crate::common::{Probe as _, Yield};
use cartel_pg::api::Client;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::schema::TypedQuery as _;
use dope::core::Backend;
use dope::core::Errno;
use dope_fiber::{
    session::Drive as _,
    task::{Join, Task},
};
use dope_test::harness::peer;
use std::{pin::pin, time::Duration};

use crate::common::{
    external::runtime::Operation,
    port::*,
    postgres::{Error, accept::Listener, retire, startup::Stream},
    topology,
    wire::checked::{Database, TextQuery},
};
use cartel_pg::{
    port::{
        Configured,
        ready::{LeastLoad, Policy, RoundRobin},
    },
    reply,
    sql::FinishError,
};
use dope::manifold::timing::Throughput;
use dope_test::turn;
use o3::base::time::Positive;

#[test]
fn isolates_open_stream() -> Result<(), topology::Failure> {
    fn run<P: Policy>() -> Result<(), topology::Failure> {
        peer::AcceptScript::with(Database::streamed, |server| {
            let plan = try_plan::<(Database, P)>(Queries::CAPACITY).expect("two in-flight replies");
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                runtime
                    .drive((), dope_fiber::fiber!('_ => async move {
                        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                        ::core::assert!(
                            turn::TEST.poll_once(stream.next()).await.is_none()
                        );
                        let tx = client.begin().await.map_err(Operation::from).expect("independent transaction");
                        let Err(reply::Error::Server(server)) = stream.next().await else {
                            panic!("stream server error")
                        };
                        ::core::assert!(tx.rollback().await.is_ok());
                        let fields = server.primary();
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
                        ::core::assert!(turn::TEST.poll_once(first.as_mut()).await.is_none());
                        ::core::assert!(turn::TEST.poll_once(waiting.as_mut()).await.is_none());
                        ::core::assert!(matches!(first.as_mut().await, Ok(())));
                        let tx = client.begin().await.map_err(Operation::from).expect("exclusive transaction");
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
            let plan = try_plan::<Empty>(Queries::slots(2, 2)).expect("one request slot per lane");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let exchange = dope_fiber::fiber!('_ => async move {
                    let tx = client.begin().await.map_err(Operation::from).expect("transaction");
                    let pinned = Client::from(&tx);
                    let (first, second) =
                        Join::new(pinned.command("SELECT 1"), pinned.command("SELECT 1")).await;
                    assert!(first.is_ok() && second.is_ok());
                    assert!(tx.commit().await.is_ok());
                });
                runtime
                    .drive((), exchange)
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
                        assert!(turn::TEST.poll_once(client.command(sql)).await.is_none());
                        let started = client.begin().await;
                        let stale = if invalid || external {
                            assert!(matches!(started, Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                cartel_pg::protocol::Reason::TransactionLease
                            )))));
                            None
                        } else {
                            let tx = started.map_err(Operation::from).expect("pipelined transaction");
                            assert!(matches!(Client::from(&tx).command("ROLLBACK").await,
                                Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                    cartel_pg::protocol::Reason::TransactionLease
                                )))
                            ));
                            assert!(matches!(Client::from(&tx).command("SELECT 1").await, Err(reply::Error::Pinned(_))));
                            Some(tx)
                        };
                        client.command("SELECT 1").await.map_err(Operation::from).expect("command with stale guard");
                        drop(stale);
                        client.command("SELECT 1").await.map_err(Operation::from).expect("command after releasing guard");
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
    for (pending, reject) in [(false, false), (false, true), (true, false), (true, true)] {
        peer::AcceptScript::with(
            move |listener| match pending {
                true => listener.finalizer(),
                false => Database::unfinished(listener, reject),
            },
            |server| {
                let plan = if pending {
                    let mut capacity = Queries::CAPACITY;
                    capacity.inflight = 1;
                    try_window::<Empty>(capacity, Positive::from_millis::<100>())
                } else {
                    try_plan::<Empty>(Queries::CAPACITY)
                }.expect("transaction capacity");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    if !pending {
                        let exchange = dope_fiber::fiber!('_ => async move {
                            let tx = client.begin().await.map_err(Operation::from).expect("transaction");
                            let result = tx.commit().await;
                            match (reject, &result) {
                                (true, Err(reply::Error::Server(server))) => {
                                    let fields = server.primary();
                                    assert_eq!((fields.code.as_str(), fields.message), ("23505", "duplicate"));
                                }
                                (false, Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                                    cartel_pg::protocol::Reason::TransactionOpen
                                )))) => {}
                                _ => panic!("commit failure"),
                            }
                            client.command("SELECT 1").await.map_err(Operation::from).expect("command after failed commit");
                        });
                        return runtime.drive((), exchange).expect("failed commit driver");
                    }
                    try_drive(runtime, client.wait_ready()).expect("PostgreSQL ready");
                    let tx = try_drive(runtime, client.begin()).expect("transaction");
                    let cause = String::from("operation rejected");
                    let cause = cause.as_str();
                    let outcome = if reject { Err(cause) } else { Ok(()) };
                    let mut finish = pin!(Task::new(tx.finish(outcome)));
                    let exchange = dope_fiber::fiber!('_ => async move {
                        assert!(turn::TEST.poll_once(finish.as_mut()).await.is_none());
                        let marker = client.next().await.map_err(Operation::from).expect("finalizer error marker");
                        assert_eq!(marker.channel(), "finalizer");
                        assert!(turn::TEST.poll_once(finish.as_mut()).await.is_none(),
                            "the received finalizer error still awaits ReadyForQuery");
                        let server = match (reject, finish.as_mut().await) {
                            (false, Err(FinishError::Commit(reply::Error::Server(server)))) => server,
                            (true, Err(FinishError::Rollback { operation, rollback: reply::Error::Server(server) })) => {
                                assert_eq!(operation, cause);
                                server
                            }
                            _ => panic!("matching finalizer failure"),
                        };
                        let fields = server.primary();
                        let expected = ("23505", "finish rejected");
                        assert_eq!((fields.code.as_str(), fields.message), expected);
                        client.command("SELECT 1").await.map_err(Operation::from).expect("command after failed finalizer");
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
    for commit in [false, true] {
        peer::AcceptScript::with(
            move |listener| {
                if !commit {
                    return Database::throttled(listener);
                }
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
                let plan = if commit {
                    try_plan::<Empty>(Queries::CAPACITY)
                } else {
                    try_window::<Empty>(Queries::CAPACITY, Positive::from_millis::<100>())
                }
                .expect("two in-flight replies on one connection");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    if commit {
                        let next = {
                            let tx = try_drive(runtime, client.begin()).expect("first transaction");
                            let mut old = pin!(Task::new(tx.commit()));
                            assert_pending(runtime, old.as_mut());
                            try_drive(runtime, client.begin()).expect("next transaction")
                        };
                        try_drive(runtime, Client::from(&next).command("SELECT 1"))
                            .expect("pinned SELECT");
                        let _frames = [(); Queries::CAPACITY.requests.frames]
                            .map(|()| try_drive(runtime, client.acquire()).expect("request frame"));
                        try_drive(runtime, next.commit()).expect("new transaction commit");
                    } else {
                        let mut old = pin!(Task::new(client.command("SELECT 1")));
                        assert_pending(runtime, old.as_mut());
                        let next = try_drive(runtime, client.begin()).expect("next transaction");
                        turn::TEST
                            .try_pause(runtime, Duration::from_millis(150))
                            .expect("old deadline");
                        assert!(matches!(
                            runtime.drive((), old.as_mut()),
                            Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                                if timeout.phase() == cartel_pg::RequestPhase::Response
                        ));
                        try_drive(runtime, next.commit()).expect("new transaction commit");
                        try_drive(runtime, client.command("SELECT 1"))
                            .expect("pooled connection reused");
                    }
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("transaction listener")?;
    }
    Ok(())
}

#[test]
fn transaction_frees_slot() -> Result<(), topology::Failure> {
    use crate::common::postgres::startup::{self, Request};
    use dope::core::driver::route::table::conn::Capacity;

    for failed in [false, true] {
        let plan = try_window::<Configured<(Empty, LeastLoad)>>(
            Queries::slots(2, 2),
            Positive::from_millis::<100>(),
        )
        .expect("transaction configuration");
        let peer = topology::Peer::try_bind(Capacity::fixed::<2>()).expect("peer listener");
        peer.try_run(plan, Duration::from_millis(1_024), |runtime| {
            let peer = runtime.inspect().listener().handle();
            let client = runtime.client(topology::App::connector);
            let mut io = turn::TEST
                .try_run(runtime, Request::try_accept(peer, startup::IDLE))
                .expect("startup driver").ok().expect("peer handshake");
            let ready = dope_fiber::fiber!('_ => async move {
                while client.live_count() == 0 {
                    Yield::new().await;
                }
            });
            turn::TEST.try_run(runtime, ready).expect("first PostgreSQL connection ready");
            assert_pending(runtime, client.command("SELECT 1"));
            assert!(
                matches!(
                    runtime.drive((), client.begin()),
                    Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                        if timeout.phase() == cartel_pg::RequestPhase::Admission
                ),
                "tx admission must time out"
            );
            turn::TEST
                .try_run(runtime, Request::Sync.try_read(&mut io))
                .expect("detached request driver")
                .expect("detached request");
            let mut waiting = pin!(Task::new(client.command("SELECT 2")));
            assert_pending(runtime, waiting.as_mut());
            let exchange = dope_fiber::fiber!('_ => async move {
                let mut second = Request::try_accept(peer, startup::IDLE).await.ok().expect("second handshake");
                assert!(Request::Sync.try_reply(&mut second, Database::DETACHED_RESPONSES[0]).await.is_ok());
                second
            });
            let (result, mut second) = turn::TEST
                .try_run(runtime, Join::new(waiting.as_mut(), exchange))
                .expect("new peer admission driver");
            result.map_err(Operation::from).expect("new peer must wake and admit the waiting query");
            let mut held = pin!(Task::new(client.command("SELECT 3")));
            assert_pending(runtime, held.as_mut());
            turn::TEST
                .try_run(runtime, Request::Sync.try_read(&mut second))
                .expect("retained request driver")
                .expect("retained request");
            let fence = b"A\0\0\0\x0c\0\0\0\x01a\0f\0";
            for (peer, response) in [
                (&mut io, Database::DETACHED_RESPONSES[usize::from(failed)]),
                (&mut second, Database::DETACHED_RESPONSES[0]),
            ] {
                for packet in [response, fence] {
                    let sent = turn::TEST.try_run(runtime, peer.write_all(packet));
                    assert!(
                        matches!(sent, Ok(Ok(()))),
                        "server response or notification"
                    );
                }
                assert!(matches!(runtime.drive((), client.next()), Ok(Ok(_))));
            }
            let tx = Request::try_exchange(runtime, &mut io, client.begin(), retire::BEGUN).expect("skip the retained completed response");
            Request::try_exchange(runtime, &mut io, tx.commit(), retire::COMMITTED).expect("least-inflight commit");
            let select = client.command("SELECT 1");
            Request::try_exchange(runtime, &mut io, select, Database::DETACHED_RESPONSES[0]).expect("same connection generation remained reusable");
        })?;
    }
    Ok(())
}
