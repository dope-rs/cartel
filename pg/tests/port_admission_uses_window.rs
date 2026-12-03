use std::cell::Cell;
use std::{
    net::{SocketAddr, TcpListener},
    pin::pin,
    time::Duration,
};

use cartel_pg::{api, port, port::config, reply};
use common::{
    port::*,
    postgres::startup::Stream as _,
    topology,
    wire::checked::{Bind, CountedBind},
};
use dope::core::executor::task::{PollFn, Task};
use dope::manifold::timing::Throughput;
use dope_test::{fibers, harness::peer::AcceptScript};
use o3::base::time::Positive;

pub mod common;

#[test]
fn startup_at_capacity() {
    AcceptScript::with(
        |listener| {
            let mut socket = listener.accept()?;
            socket.try_start(None)?;
            socket.recover()
        },
        |server| {
            let mut capacity = Queries::try_cancel().expect("PG capacity").capacities();
            capacity.inflight = 1;
            capacity.requests.frames = 1;
            let plan = port::Port::<Queries>::plan(
                Queries::try_config().expect("database config"),
                config::Config::new(capacity).expect("single request frame"),
            );
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |runtime| {
                    let client = runtime.root_client();
                    let query = client.command("SELECT 1");
                    let result = fibers::TEST
                        .try_run(runtime, query)
                        .expect("admission driver");
                    assert!(
                        result.is_ok(),
                        "startup with full request pool: {:?}",
                        result.as_ref().err().map(reply::Error::kind)
                    );
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("PG peer worker")
                .expect("startup and query wire");
        },
    )
    .expect("PG peer");
}

#[test]
fn admission_uses_window() {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let capacity = config::Capacities {
        connections: 1,
        inflight: 1,
        admission_waiters: 2,
        requests: config::Request {
            frames: 1,
            frame_bytes: 128,
        },
        responses: config::Response {
            items: 1,
            bytes: 128,
            frame_bytes: 128,
        },
        notifications: config::Notification {
            items: 1,
            bytes: 128,
        },
    };
    let config = config::Config::with_window(capacity, Positive::from_millis::<5>());
    let config = config.expect("valid pg configuration");
    {
        let plan =
            port::Port::<Bind>::plan(Queries::try_config().expect("database config"), config);
        topology::try_run(
            plan,
            addr,
            (1, 1_024),
            Throughput,
            |runtime| {
                let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                let mut held = Some(client.command("SELECT 1"));
                let mut waiting = pin!(Task::new(client.acquire()));
                let acquired = runtime
                    .drive(PollFn::new(|context| {
                        let poll = context.poll(waiting.as_mut());
                        if held.is_some() {
                            assert!(poll.is_pending());
                            drop(held.take());
                        }
                        poll
                    }))
                    .expect("frame drive")
                    .ok()
                    .expect("released frame wakes acquisition");
                let calls = Cell::new(0);
                let params = (&calls, &calls);
                let lease = client.acquire();
                let mut rows = pin!(Task::new(dope_fiber::fiber!('_ => async move {
                    lease
                        .await?
                        .run_all::<CountedBind, _, _>(params)
                        .await
                })));
                assert!(
                    runtime
                        .drive(fibers::TEST.poll_once(rows.as_mut()))
                        .expect("exhausted frame")
                        .is_none()
                );
                fibers::TEST
                    .try_pause(runtime, Duration::from_millis(10))
                    .expect("original deadline fires");
                let mut query = pin!(Task::new(acquired.command("SELECT 1")));
                assert!(
                    matches!(
                    runtime.drive(fibers::TEST.poll_once(query.as_mut())),
                    Ok(Some(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))))
                    if timeout.phase() == cartel_pg::RequestPhase::Admission
                    ),
                    "request admission must time out"
                );
                assert!(matches!(
                    runtime.drive(rows.as_mut()),
                    Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                        if timeout.phase() == cartel_pg::RequestPhase::Admission
                ));
                assert_eq!(calls.get(), 0);
                let acquired = runtime
                    .drive(client.acquire())
                    .expect("frame drive")
                    .ok()
                    .expect("request frame");
                fibers::TEST
                    .try_pause(runtime, Duration::from_millis(10))
                    .expect("failed request deadline fires");
                assert!(matches!(
                    runtime.drive(acquired.command("SELECT\0")),
                    Ok(Err(reply::Error::Driver(cartel_pg::Error::Request(
                        cartel_pg::protocol::encode::Error::StatementSqlNul { position: 6 }
                    ))))
                ));
            },
            |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
            },
        )
        .expect("PostgreSQL topology");
    }
}
