use crate::common::postgres;
use cartel_pg::{api, port, port::config};
use common::{
    port::*,
    postgres::{SELECT_ONE_IDLE, startup::Stream},
    topology,
};
use dope::core::Backend;
use dope::core::Errno;
use dope::core::dope_sys::io::poll::Entry;
use dope::core::dope_sys::io::poll::Poll as _;
use dope::core::executor::task::{self, PollFn, batch};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::AcceptScript;
use std::array;
use std::os::fd::AsFd as _;
use std::pin::pin;
use std::time::Duration;

pub mod common;

#[test]
fn batch_wake_after_yield() -> Result<(), topology::Failure> {
    use cartel_pg::{Error::RequestTimeout, reply::Error::Driver};
    use common::{
        postgres::{
            group::{CATALOG_READY, DUPLICATE_AND_NOTIFY, MIXED_ROW_AND_NOTIFY},
            startup::{self, Request},
        },
        wire::checked::{Database, MixedRow},
    };
    use dope::core::driver::route::table::conn::Capacity;
    use dope_test::fibers;
    use o3::base::time::Positive;
    use std::task::Poll;

    let mut capacity = Queries::CAPACITY;
    capacity.connections = 3;
    capacity.inflight = 3;
    capacity.requests.frames = 3;
    capacity.responses.items = 3;
    let config = <config::Config>::with_window(capacity, Positive::from_millis::<300>())
        .expect("request window");
    let plan = port::Port::<Database>::plan(Queries::try_config().expect("database"), config);
    let peer = topology::Peer::try_bind(Capacity::fixed::<3>()).expect("listener");
    peer.try_run(plan, Duration::from_secs(1), |runtime| {
        let client = runtime.client(topology::App::connector);
        let peer = runtime.inspect().listener().handle();
        let mut batch = pin!(task::Task::new(MixedRow::all_rows_each(client, &[(); 3])));
        let mut peers = array::from_fn::<_, 3, _>(|index| {
            runtime
                .drive(dope_fiber::fiber!('_ => async move {
                    let mut io = peer.accept().await.ok().expect("peer");
                    Request::Startup.try_read(&mut io).await.expect("startup");
                    assert!(io.write_all(startup::AUTHENTICATED).await.is_ok());
                    Request::Sync.try_read(&mut io).await.expect("prepare");
                    assert!(io.write_all(CATALOG_READY).await.is_ok());
                    while client.live_count() != index + 1 {
                        fibers::Yield::new().await;
                    }
                    io
                }))
                .expect("handshake")
        });
        let results = runtime
            .drive(dope_fiber::fiber!('_ => async move {
                assert!(fibers::TEST.poll_once(batch.as_mut()).await.is_none());
                for io in &mut peers {
                    Request::Sync.try_read(io).await.expect("one query per peer");
                }
                assert!(peers[2].write_all(MIXED_ROW_AND_NOTIFY).await.is_ok());
                assert_eq!(client.next().await.ok().expect("third reply").payload(), "f");
                PollFn::new(|cx| {
                    let work = cx.work();
                    while work.remaining() > 2 {
                        let _ = work.permit();
                    }
                    assert!(cx.poll(batch.as_mut()).is_pending());
                    Poll::Ready(())
                }).await;
                assert!(peers[1].write_all(DUPLICATE_AND_NOTIFY).await.is_ok());
                assert_eq!(client.next().await.ok().expect("second reply").payload(), "f");
                batch.as_mut().await
            }))
            .expect("batch");
        let [Err(Driver(RequestTimeout(elapsed))), Err(error), Ok(rows)] = results.as_slice()
        else {
            panic!("expected timeout, server error and rows")
        };
        assert_eq!(elapsed.phase(), cartel_pg::RequestPhase::Response);
        assert_eq!(
            error
                .as_server()
                .expect("server error")
                .fields()
                .code()
                .as_str(),
            "23505"
        );
        assert_eq!(rows.iter().next().expect("row").expect("decode").low, 7);
    })
}

#[test]
fn batch_cancel_late_reply() -> Result<(), topology::Failure> {
    use common::{
        postgres::{Frame, group::COMMAND_ERROR, startup::IDLE},
        wire::checked::{Database, MixedRow},
    };
    use dope_test::{fibers, harness::peer::TcpScript};

    TcpScript::with(|peer| {
        Database::begin(peer)?;
        for _ in 0..2 { postgres::read_empty(peer, b'S')?; }
        peer.write_all(&SELECT_ONE_IDLE)?;
        peer.notify(&[(1, "batch", "first")])?;
        postgres::read_empty(peer, b'S')?;
        peer.write_all(&SELECT_ONE_IDLE)?;
        peer.notify(&[(1, "batch", "second")])?;
        for _ in 0..3 { postgres::read_empty(peer, b'S')?; }
        for _ in 0..2 { peer.write_all(&SELECT_ONE_IDLE)?; }
        peer.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
        peer.write_all(IDLE)?;
        for _ in 0..2 { peer.write_all(&SELECT_ONE_IDLE)?; }
        peer.read_closed()
    }, |peer| {
        let capacity = config::Capacities {
            inflight: 6,
            requests: config::Request { frames: 6, ..Queries::CAPACITY.requests },
            responses: config::Response { items: 6, ..Queries::CAPACITY.responses },
            ..Queries::CAPACITY
        };
        let plan = try_plan::<Database>(capacity).expect("database");
        topology::try_run(plan, peer.addr(), (1, 1_024), Throughput, |runtime| {
            let client: api::Client<'_, '_, '_, _> = runtime.root_client();
            assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
            let input = [(); 3];
            let mut batch = pin!(task::Task::new(MixedRow::all_rows_each(client, &input)));
            assert!(matches!(runtime.drive(fibers::TEST.poll_once(batch.as_mut())), Ok(None)));
            assert!(matches!(runtime.drive(client.next()), Ok(Ok(marker)) if marker.payload() == "first"));
            assert!(matches!(runtime.drive(fibers::TEST.poll_once(batch.as_mut())), Ok(None)));
            let mut fence = pin!(task::Task::new(client.command("SELECT 1")));
            assert!(matches!(runtime.drive(fibers::TEST.poll_once(fence.as_mut())), Ok(None)));
            assert!(matches!(runtime.drive(client.next()), Ok(Ok(marker)) if marker.payload() == "second"));
            batch.as_mut().set(task::Task::new(MixedRow::all_rows_each(client, &input)));
            let mut results = runtime.drive(batch.as_mut()).expect("replacement batch");
            assert!(matches!(runtime.drive(fence.as_mut()), Ok(Ok(()))));
            assert!(matches!(results.next(), Some(Err(error))
                if matches!(error.as_server(), Some(report) if report.fields().code().as_str() == "23505")));
            assert!(matches!(results.next(), Some(Ok(rows)) if rows.is_empty()));
        })?;
        peer.finish().expect("peer").expect("wire");
        Ok(())
    }).expect("listener")
}

#[test]
fn batch_native_deadline() -> Result<(), topology::Failure> {
    use common::{
        postgres::{Frame, group::COMMAND_ERROR, startup::IDLE},
        wire::checked::{Database, MixedRow},
    };
    use dope_test::{fibers, harness::peer::TcpScript};
    use o3::base::time::Positive;

    TcpScript::with(|peer| {
        Database::begin(peer)?;
        for _ in 0..2 { postgres::read_empty(peer, b'S')?; }
        peer.write_all(&SELECT_ONE_IDLE)?;
        peer.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
        peer.write_all(IDLE)?;
        peer.notify(&[(1, "batch", "early")])?;
        postgres::read_empty(peer, b'S')?;
        peer.write_all(&SELECT_ONE_IDLE)?;
        peer.write_all(&SELECT_ONE_IDLE)?;
        peer.read_closed()
    }, |peer| {
        let capacity = config::Capacities {
            inflight: 4,
            requests: config::Request { frames: 4, ..Queries::CAPACITY.requests },
            responses: config::Response { items: 4, ..Queries::CAPACITY.responses },
            ..Queries::CAPACITY
        };
        let config = <config::Config>::with_window(capacity, Positive::from_millis::<150>())
            .expect("request window");
        let plan = port::Port::<Database>::plan(Queries::try_config().expect("database"), config);
        topology::try_run(plan, peer.addr(), (1, 1_024), Throughput, |runtime| {
            let client: api::Client<'_, '_, '_, _> = runtime.root_client();
            assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
            let mut batch = pin!(task::Task::new(MixedRow::all_rows_each(client, &[(); 3])));
            assert!(matches!(runtime.drive(fibers::TEST.poll_once(batch.as_mut())), Ok(None)));
            assert!(matches!(runtime.drive(client.next()), Ok(Ok(marker)) if marker.payload() == "early"));
            fibers::TEST.try_pause(runtime, Duration::from_millis(225)).expect("deadline");
            assert!(matches!(runtime.drive(client.command("SELECT 1")), Ok(Ok(()))));
            let mut results = runtime.drive(batch.as_mut()).expect("batch");
            assert!(matches!(results.next(), Some(Ok(rows)) if rows.is_empty()));
            assert!(matches!(results.next(), Some(Err(error))
                if matches!(error.as_server(), Some(report) if report.fields().code().as_str() == "23505")));
            assert!(matches!(results.next(), Some(Err(cartel_pg::reply::Error::Driver(
                cartel_pg::Error::RequestTimeout(elapsed)))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
        })?;
        peer.finish().expect("peer").expect("wire");
        Ok(())
    }).expect("listener")
}

#[test]
fn rotates_shared_admission() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |listener| {
            let sockets = [(); 3].map(|()| {
                let mut socket = listener
                    .accept_in(Some(Duration::from_secs(1)))
                    .expect("peer connection");
                Stream::try_start(&mut socket, None).expect("peer handshake");
                socket
            });

            let mut entries = sockets
                .each_ref()
                .map(|socket| Entry::readable(socket.as_fd()));
            let mut choices = [0; 4];
            for step in 0..6 {
                let events =
                    Backend::wait::<_, Errno>(&mut entries, 1_000).expect("round-robin readiness");
                let index = events
                    .entries()
                    .iter()
                    .position(|entry| entry.is_readable())
                    .expect("round-robin request");
                let socket = &sockets[index];
                let parse = socket.tagged(b'P').expect("Parse frame");
                let command = usize::from(parse[8] - b'0');
                postgres::read_empty(socket, b'S').expect("round-robin request");
                match step {
                    0..4 => {
                        choices[command] = index;
                        if step == 3 {
                            assert_eq!(choices[0], choices[3]);
                            assert_ne!(choices[0], choices[1]);
                            assert_ne!(choices[0], choices[2]);
                            assert_ne!(choices[1], choices[2]);
                            sockets[choices[2]]
                                .write_all(&SELECT_ONE_IDLE)
                                .expect("release Z reserve");
                        }
                    }
                    4 => {
                        assert_eq!((command, index), (4, choices[2]));
                        sockets[choices[0]]
                            .write_all(&SELECT_ONE_IDLE)
                            .expect("release shared entry");
                    }
                    _ => {
                        assert_eq!(command, 5);
                        for lane in [choices[0], choices[1], index, choices[2]] {
                            sockets[lane]
                                .write_all(&SELECT_ONE_IDLE)
                                .expect("remaining replies");
                        }
                    }
                }
            }
        },
        |server| {
            let capacity = config::Capacities {
                connections: 3,
                inflight: 4,
                admission_waiters: 2,
                requests: config::Request {
                    frames: 6,
                    frame_bytes: 512,
                },
                responses: config::Response {
                    items: 4,
                    bytes: 512,
                    frame_bytes: 128,
                },
                notifications: config::Notification {
                    items: 1,
                    bytes: 128,
                },
            };
            let config = <config::Config>::new(capacity).expect("valid pg configuration");
            {
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    config,
                );
                topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                    let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                    assert!(
                        matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))),
                        "all PostgreSQL connections ready"
                    );

                    let mut pool = runtime
                        .drive(batch::Pool::<4>::acquire())
                        .expect("batch driver")
                        .expect("batch slots");
                    let queries = batch::Join::from_map(&mut pool, [0, 1, 2, 3], |index| {
                        dope_fiber::fiber!('_ => async move {
                            let sql = ["SELECT 0", "SELECT 1", "SELECT 2", "SELECT 3"][index];
                            assert!(client.command(sql).await.is_ok());
                            if index == 2 {
                                let (waiting, marker) = task::Join::new(
                                    client.command("SELECT 4"),
                                    client.command("SELECT 5"),
                                ).await;
                                assert!(waiting.is_ok() && marker.is_ok());
                            }
                        })
                    });
                    let mut queries = pin!(task::Task::new(queries));
                    runtime
                        .drive(PollFn::new(|context| {
                            let result = context.poll(queries.as_mut());
                            let work = context.work();
                            while work.remaining() > 1 {
                                let _ = work.permit();
                            }
                            if result.is_pending() {
                                context.waker().wake();
                            }
                            result
                        }))
                        .expect("saturated driver")
                        .expect("independent query wakes");
                })?;
            }
            server.finish().expect("server");
            Ok(())
        },
    )
    .expect("round-robin peer")
}
