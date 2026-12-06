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
    wire::checked::{Bind, CountedBind, Database, MixedRow},
};
use dope::core::executor::task::{PollFn, Task, wait};
use dope::manifold::timing::Throughput;
use dope_test::{fibers, harness::peer::AcceptScript};
use o3::base::time::Positive;

pub mod common;

#[test]
fn rejects_reversed_backoff() {
    use dope::core::driver::route::table::conn::Capacity;
    use dope::manifold::service::health;

    let plan = || try_plan::<Queries>(Queries::CAPACITY).expect("port configuration");
    let peer = topology::Peer::try_bind(Capacity::fixed::<1>()).expect("peer listener");
    let address = ([127, 0, 0, 1], 0).into();
    let mut entered = false;
    let direct = topology::try_run(plan(), address, (1, 0), Throughput, |_| entered = true);
    let paired = peer.try_run(plan(), Duration::ZERO, |_| entered = true);
    for result in [direct, paired] {
        assert!(
            matches!(result, Err(topology::Failure::Health(health::Error::Order { base, maximum }))
            if base == Duration::from_millis(1) && maximum.is_zero())
        );
    }
    assert!(!entered);
}

#[test]
fn startup_at_capacity() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |listener| {
            let mut socket = listener.accept()?;
            socket.try_start(None)?;
            socket.recover()
        },
        |server| {
            let mut capacity = Queries::CAPACITY;
            capacity.inflight = 1;
            capacity.requests.frames = 1;
            let plan = try_plan::<Queries>(capacity).expect("single request frame");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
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
            })?;
            server
                .finish()
                .expect("PG peer worker")
                .expect("startup and query wire");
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
                .drive(MixedRow::all_rows_each(client, &[(), ()]))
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
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let config = <config::Config>::with_window(Queries::ONE_INFLIGHT, Positive::from_millis::<5>())
        .expect("valid pg configuration");
    {
        let plan =
            port::Port::<Bind>::plan(Queries::try_config().expect("database config"), config);
        topology::try_run(plan, addr, (1, 1_024), Throughput, |runtime| {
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
        })?;
    }
    Ok(())
}
