use crate::common::{Probe as _, Yield, postgres};
use cartel_pg::{port, port::config};
use common::{
    external::runtime::Operation,
    port::*,
    postgres::{
        Frame, SELECT_ONE_IDLE,
        accept::Listener as _,
        group::{CATALOG_READY, COMMAND_ERROR, DUPLICATE_AND_NOTIFY, MIXED_ROW_AND_NOTIFY},
        startup::{IDLE, Request, Stream},
    },
    topology,
    wire::checked::{Database, MixedRow},
};
use dope::core::Backend;
use dope::core::Errno;
use dope::core::dope_sys::io::poll::Entry;
use dope::core::dope_sys::io::poll::Poll as _;
use dope::manifold::timing::Throughput;
use dope_fiber::{
    session::Drive as _,
    task::{self, PollFn, batch},
};
use dope_test::{
    harness::peer::{AcceptScript, TcpScript},
    turn,
};
use o3::base::time::Positive;
use std::array;
use std::os::fd::AsFd as _;
use std::pin::pin;
use std::time::Duration;

pub mod common;

#[test]
fn batch_wake_after_yield() -> Result<(), topology::Failure> {
    use cartel_pg::{Error::RequestTimeout, reply::Error::Driver};
    use dope::core::driver::route::table::conn::Capacity;
    use std::task::Poll;

    let plan = try_window::<port::Configured<Database>>(
        Queries::slots(3, 3),
        Positive::from_millis::<300>(),
    )
    .expect("request window");
    let peer = topology::Peer::try_bind(Capacity::fixed::<3>()).expect("listener");
    peer.try_run(plan, Duration::from_secs(1), |runtime| {
        let client = runtime.client(topology::App::connector);
        let peer = runtime.inspect().listener().handle();
        let mut batch = pin!(task::Task::new(MixedRow::all_rows_each(client, &[(); 3])));
        let mut peers = array::from_fn::<_, 3, _>(|index| {
            runtime
                .drive((), dope_fiber::fiber!('_ => async move {
                    let io = Request::try_accept(peer, CATALOG_READY).await.ok().expect("peer handshake");
                    while client.live_count() != index + 1 {
                        Yield::new().await;
                    }
                    io
                }))
                .expect("handshake")
        });
        let results = runtime
            .drive((), dope_fiber::fiber!('_ => async move {
                assert!(turn::TEST.poll_once(batch.as_mut()).await.is_none());
                for io in &mut peers {
                    Request::Sync.try_read(io).await.expect("one query per peer");
                }
                assert!(peers[2].write_all(MIXED_ROW_AND_NOTIFY).await.is_ok());
                assert_eq!(client.next().await.map_err(Operation::from).expect("third reply").payload(), "f");
                PollFn::new(|cx| {
                    let work = cx.work();
                    while work.remaining() > 2 {
                        let _ = work.permit();
                    }
                    assert!(cx.poll(batch.as_mut()).is_pending());
                    Poll::Ready(())
                }).await;
                assert!(peers[1].write_all(DUPLICATE_AND_NOTIFY).await.is_ok());
                assert_eq!(client.next().await.map_err(Operation::from).expect("second reply").payload(), "f");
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
                .primary()
                .code
                .as_str(),
            "23505"
        );
        assert_eq!(rows.iter().next().expect("row").expect("decode").low, 7);
    })
}

#[test]
fn batch_late_reply() -> Result<(), topology::Failure> {
    for (replace, slots, window) in [
        (true, 6, config::DEFAULT_OPERATION_WINDOW),
        (false, 4, Positive::from_millis::<150>()),
    ] {
        TcpScript::with(|peer| {
            Database::begin(peer)?;
            postgres::read_empty(peer, b'S')?;
            peer.recover()?;
            if replace {
                peer.notify(&[(1, "batch", "first")])?;
                peer.recover()?;
                peer.notify(&[(1, "batch", "second")])?;
                for _ in 0..3 {
                    postgres::read_empty(peer, b'S')?;
                }
                for _ in 0..2 {
                    peer.write_all(&SELECT_ONE_IDLE)?;
                }
            }
            peer.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
            peer.write_all(IDLE)?;
            if !replace {
                peer.notify(&[(1, "batch", "early")])?;
                postgres::read_empty(peer, b'S')?;
            }
            for _ in 0..2 {
                peer.write_all(&SELECT_ONE_IDLE)?;
            }
            peer.read_closed()
        }, |peer| -> Result<(), topology::Failure> {
            let plan = try_window::<Database>(Queries::slots(1, slots), window).expect("window");
            topology::try_run(plan, peer.addr(), (1, 1_024), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let input = [(); 3];
                let mut batch = pin!(task::Task::new(MixedRow::all_rows_each(client, &input)));
                assert_pending(runtime, batch.as_mut());
                let marker = if replace { "first" } else { "early" };
                assert_eq!(try_drive(runtime, client.next()).expect("batch").payload(), marker);
                if replace {
                    assert_pending(runtime, batch.as_mut());
                    let mut fence = pin!(task::Task::new(client.command("SELECT 1")));
                    assert_pending(runtime, fence.as_mut());
                    assert_eq!(try_drive(runtime, client.next()).expect("batch").payload(), "second");
                    batch.as_mut().set(task::Task::new(MixedRow::all_rows_each(client, &input)));
                    let mut results = runtime.drive((), batch.as_mut()).expect("replacement batch");
                    try_drive(runtime, fence.as_mut()).expect("fence");
                    assert!(matches!(results.next(), Some(Err(error))
                        if matches!(error.as_server(), Some(report) if report.primary().code.as_str() == "23505")));
                    assert!(matches!(results.next(), Some(Ok(rows)) if rows.is_empty()));
                } else {
                    turn::TEST.try_pause(runtime, Duration::from_millis(225)).expect("deadline");
                    try_drive(runtime, client.command("SELECT 1")).expect("response deadline command");
                    let mut results = runtime.drive((), batch.as_mut()).expect("batch");
                    assert!(matches!(results.next(), Some(Ok(rows)) if rows.is_empty()));
                    assert!(matches!(results.next(), Some(Err(error))
                        if matches!(error.as_server(), Some(report) if report.primary().code.as_str() == "23505")));
                    assert!(matches!(results.next(), Some(Err(cartel_pg::reply::Error::Driver(
                        cartel_pg::Error::RequestTimeout(elapsed)))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
                }
            })?;
            peer.finish()??;
            Ok(())
        }).expect("listener")?;
    }
    Ok(())
}

#[test]
fn rotates_shared_admission() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |listener| {
            let sockets = [(); 3].map(|()| {
                listener
                    .try_start(Some(Duration::from_secs(1)), None)
                    .expect("peer handshake")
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
            let mut capacity = Queries::slots(3, 4);
            capacity.requests.frames = 6;
            capacity.responses.bytes = 512;
            {
                let plan = try_plan::<Empty>(capacity).expect("valid pg configuration");
                topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");

                    let mut pool = runtime
                        .drive((), batch::Pool::<4>::acquire())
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
                        .drive(
                            (),
                            PollFn::new(|context| {
                                let result = context.poll(queries.as_mut());
                                let work = context.work();
                                while work.remaining() > 1 {
                                    let _ = work.permit();
                                }
                                if result.is_pending() {
                                    context.waker().wake();
                                }
                                result
                            }),
                        )
                        .expect("saturated driver")
                        .expect("independent query wakes");
                })?;
            }
            server.finish()?;
            Ok(())
        },
    )
    .expect("round-robin peer")
}
