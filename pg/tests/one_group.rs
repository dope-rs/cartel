use cartel_pg::api::Client;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::schema::TypedQuery as _;
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::{num::NonZero, pin::pin, time::Duration};

use cartel_pg::{
    api::results::group::{Outcome, Position},
    port::{Configured, config::DEFAULT_OPERATION_WINDOW},
    reply,
    sql::FinishError,
};
use common::{
    port::{Queries, Reply},
    postgres::{
        Error, Frame,
        group::{self, COMMAND_ERROR},
        read_empty, retire,
        startup::{self, Stream as _},
    },
    topology,
    wire::checked::{Database, TextQuery},
};
use dope::core::executor::task::Task;
use dope::manifold::timing::Throughput;
use dope_test::{fibers, harness::peer::TcpScript};
use o3::base::time::Positive;

pub mod common;

const RECOVERY_ERROR: &[u8] = b"SERROR\0VERROR\0CXX000\0Mrecovery\0\0";

#[test]
fn deadline_keeps_results() -> Result<(), topology::Failure> {
    for (ending, settled) in [(startup::IDLE, true), (&[][..], false)] {
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                Database::complete(socket, 3, b"retained")?;
                socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
                socket.write_all(ending)?;
                socket.write_all(&Frame::new(b'A', b"\0\0\0\x01group\0settled\0").encode())?;
                socket.read_closed()
            },
            |server| -> Result<(), topology::Failure> {
                let plan = Queries::try_groups::<Database>(Queries::GROUPS, Positive::from_millis::<50>())
                    .expect("bounded group deadline");
                topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut out = MaybeUninit::uninit();
                    let mut group = pin!(Task::new(client.run_group::<TextQuery, _, _, 3>([(); 3], &mut out)));
                    assert!(runtime.drive((), fibers::TEST.poll_once(group.as_mut())).expect("admission driver").is_none());
                    let marker = runtime.drive((), client.next()).expect("notification driver").expect("Sync marker");
                    assert_eq!(marker.payload(), "settled");
                    fibers::TEST.try_pause(runtime, Duration::from_millis(50)).expect("group deadline driver");
                    let failure = runtime.drive((), group.as_mut()).expect("group driver").err().expect("expired group");
                    assert_eq!(failure.sync().map(Result::is_ok), settled.then_some(true));
                    let [first, server, tail] = [0, 1, 2].map(|i| failure.outcome(i).expect("command"));
                    assert!(matches!(first, Outcome::Completed(row) if row.decode().expect("completed row").lease == 3));
                    assert!(matches!(server, Outcome::Server));
                    assert!(matches!((settled, tail), (true, Outcome::Skipped) | (false, Outcome::Unobserved)));
                    assert_eq!(failure.diagnostic(1).expect("command error").code.as_str(), "23505");
                    assert!(matches!(failure.cause(), Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(elapsed))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
                })?;
                server.finish()??;
                Ok(())
            },
        )
        .expect("group peer")?;
    }
    Ok(())
}

#[test]
fn rows_outlive_group() -> Result<(), topology::Failure> {
    use common::postgres::startup::Request;
    use dope::core::driver::route::table::conn::Capacity;
    use dope::core::executor::task::Join;

    let plan =
        Queries::try_groups::<Configured<Database>>(Queries::GROUPS, DEFAULT_OPERATION_WINDOW)
            .expect("bounded group config");
    let peer = topology::Peer::try_bind(Capacity::fixed::<1>()).expect("peer listener");
    peer.try_run(plan, Duration::from_secs(1), |runtime| {
        let peer = runtime.inspect().listener().handle();
        let client = runtime.client(topology::App::connector);
        let mut io = fibers::TEST
            .try_run(
                runtime,
                dope_fiber::fiber!('_ => async move {
                    let io = Request::try_accept(peer, group::CATALOG_READY).await.ok().expect("peer handshake");
                    client.wait_ready().await.expect("ready PostgreSQL");
                    io
                }),
            )
            .expect("startup driver");
        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
        let mut out = MaybeUninit::uninit();
        let mut group = pin!(Task::new(
            client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out)
        ));
        let (rows, mut io) = fibers::TEST
            .try_run(
                runtime,
                dope_fiber::fiber!('_ => async move {
                    assert!(fibers::TEST.poll_once(stream.next()).await.is_none());
                    assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(Request::Sync.try_reply(&mut io, Database::DETACHED_RESPONSES[0]).await.is_ok());
                    drop(stream);
                    assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(Request::Sync.try_reply(&mut io, group::ROWS_COMPLETED).await.is_ok());
                    let marker = client.next().await.expect("completion marker");
                    assert_eq!(marker.channel(), "group");
                    assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(io.write_all(startup::IDLE).await.is_ok());
                    let rows = group.as_mut().await.ok().expect("completed group");
                    (rows, io)
                }),
            )
            .expect("group driver");
        let exchange = Request::Sync.try_reply(&mut io, group::NEXT_ROW);
        let mut later = MaybeUninit::uninit();
        let (next, sent) = fibers::TEST
            .try_run(
                runtime,
                Join::new(
                    client.run_group::<TextQuery, _, _, 1>([()], &mut later),
                    exchange,
                ),
            )
            .expect("next group driver");
        assert!(sent.is_ok());
        let next = next.ok().expect("active group owner released");
        assert_eq!(rows[0].decode().expect("retained first").name, "first");
        assert_eq!(rows[1].decode().expect("retained second").lease, 7);
        assert_eq!(next[0].decode().expect("next row").lease, 11);
    })
}

#[test]
fn errors_survive_finish() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            socket.write_all(retire::BEGUN)?;
            read_empty(socket, b'S')?;
            Database::complete(socket, 3, b"retained")?;
            socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
            socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?;
            socket.write_all(&Frame::new(b'Z', b"E").encode())?;
            socket.sync(retire::ROLLED_BACK)?;
            socket.sync(group::NEXT_ROW)?;
            socket.read_closed()
        },
        |server| {
            let plan = Queries::try_groups::<Database>(Queries::GROUPS, DEFAULT_OPERATION_WINDOW)
                .expect("bounded group config");
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let out = &mut MaybeUninit::uninit();
                let failure = match runtime.drive((), dope_fiber::fiber!('_ => async move {
                    let tx = client.begin().await.expect("transaction");
                    let outcome = Client::from(&tx).run_group::<TextQuery, _, _, 3>([(); 3], out).await;
                    tx.finish(outcome).await
                })).expect("group transaction driver").err().expect("group failure") {
                    FinishError::Operation(failure) => failure,
                    FinishError::Commit(error) | FinishError::Rollback { rollback: error, .. } =>
                        panic!("rolled back group failure: {:?}", Reply::from(&error)),
                };
                assert!(matches!(failure.sync(), Some(Ok(()))));
                assert!(matches!([0, 1, 2].map(|i| failure.outcome(i).expect("command")), [Outcome::Completed(row), Outcome::Server, Outcome::Skipped] if row.decode().expect("retained row").name == "retained"));
                let mut details = failure.diagnostics().iter().map(|entry| (entry.position, entry.fields.code.as_str(), entry.fields.message));
                assert_eq!([(); 3].map(|()| details.next()), [Some((Position::Command(1), "23505", "duplicate")), Some((Position::Recovery, "XX000", "recovery")), None]);
                drop(details);
                assert!(failure.diagnostic(2).is_none());
                assert!(failure.diagnostic(usize::MAX).is_none());
                let later = &mut MaybeUninit::uninit();
                let blocked = runtime.drive((), client.run_group::<TextQuery, _, _, 1>([()], later))
                    .expect("group driver").err().expect("retained diagnostics");
                assert!(matches!(blocked.cause(), Some(reply::Error::Driver(cartel_pg::Error::GroupRecordCapacity))));
                drop(blocked);
                drop(failure);
                let next = runtime.drive((), client.run_group::<TextQuery, _, _, 1>([()], later))
                    .expect("group driver").ok().expect("released diagnostics");
                assert_eq!(next[0].decode().expect("next row").lease, 11);
            })?;
            server.finish()?.map_err(topology::Failure::from)
},
    )
    .expect("group peer")
}

#[test]
fn sync_keeps_commands() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            for (id, name) in [(3, b"first".as_slice()), (7, b"second".as_slice())] {
                socket.write_all(&Frame::new(b'2', &[]).encode())?;
                socket.write_all(&Frame::new(b'D', &Database::text(id, name)).encode())?;
                for tail in 0..16 {
                    socket
                        .write_all(&Frame::new(b'D', &Database::text(id * 100 + tail, b"tail")).encode())?;
                }
                socket.write_all(&Frame::new(b'C', b"SELECT 17\0").encode())?;
            }
            socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = Queries::try_groups::<Database>(Queries::GROUPS, DEFAULT_OPERATION_WINDOW)
                .expect("bounded group config");
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut out = MaybeUninit::uninit();
                let failure = runtime.drive((), client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out)).expect("group driver").err().expect("late Sync failure");
                assert!(matches!(failure.sync(), Some(Ok(()))));
                assert!(matches!([0, 1].map(|i| failure.outcome(i).expect("command")), [Outcome::Completed(first), Outcome::Completed(second)] if first.decode().expect("first row").lease == 3 && second.decode().expect("second row").lease == 7));
                let detail = failure.diagnostics().iter().next().expect("Sync diagnostic");
                assert_eq!((detail.position, detail.fields.code.as_str()), (Position::Sync, "23505"));
            })?;
            server.finish()??;
            Ok(())
},
    )
    .expect("group peer")
}

#[test]
fn classify_error_scope() -> Result<(), topology::Failure> {
    for (detail, ready, position) in group::SCOPES {
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                socket.write_all(&Frame::new(b'E', detail).encode())?;
                if ready {
                    socket.write_all(startup::IDLE)?;
                    socket.read_closed()
                } else {
                    socket.shutdown(Shutdown::Both).map_err(Error::Io)
                }
            },
            |server| {
                let plan =
                    Queries::try_groups::<Database>(Queries::GROUPS, DEFAULT_OPERATION_WINDOW)
                        .expect("bounded group config");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut out = MaybeUninit::uninit();
                    let failure = runtime
                        .drive(
                            (),
                            client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out),
                        )
                        .expect("group driver")
                        .err()
                        .expect("server failure");
                    let detail = failure
                        .diagnostics()
                        .iter()
                        .next()
                        .expect("retained diagnostic");
                    assert_eq!(detail.position, position);
                    if ready {
                        assert!(matches!(failure.sync(), Some(Ok(()))));
                        assert!(matches!(
                            [0, 1].map(|i| failure.outcome(i).expect("command")),
                            [Outcome::Server, Outcome::Skipped]
                        ));
                    } else {
                        assert!(matches!(failure.sync(), Some(Err(_))));
                        assert!(matches!(
                            [0, 1].map(|i| failure.outcome(i).expect("command")),
                            [Outcome::Interrupted(_), Outcome::Interrupted(_)]
                        ));
                    }
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("group peer")?;
    }
    Ok(())
}

#[test]
fn capacity_keeps_error() -> Result<(), topology::Failure> {
    for records in [true, false] {
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
                socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?;
                socket.read_closed()
            },
            |server| {
                let mut limits = Queries::GROUPS;
                if records {
                    limits.records = NonZero::<usize>::MIN;
                } else {
                    limits.bytes = NonZero::new(COMMAND_ERROR.len()).expect("bytes");
                }
                let plan = Queries::try_groups::<Database>(limits, DEFAULT_OPERATION_WINDOW)
                    .expect("bounded group config");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut out = MaybeUninit::uninit();
                    let failure = runtime
                        .drive(
                            (),
                            client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out),
                        )
                        .expect("group driver")
                        .err()
                        .expect("diagnostic capacity failure");
                    assert_eq!(failure.diagnostics().len(), 1);
                    let first = failure.diagnostic(0).expect("first diagnostic");
                    assert_eq!((first.code.as_str(), first.message), ("23505", "duplicate"));
                    assert!(matches!(
                        [0, 1].map(|i| failure.outcome(i).expect("command")),
                        [Outcome::Server, Outcome::Interrupted(_)]
                    ));
                    assert!(match failure.sync() {
                        Some(Err(reply::Error::Driver(
                            cartel_pg::Error::GroupDiagnosticRecords { capacity },
                        ))) if records => capacity.get() == 1,
                        Some(Err(reply::Error::Driver(
                            cartel_pg::Error::GroupDiagnosticBytes(_),
                        ))) if !records => true,
                        _ => false,
                    });
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("group peer")?;
    }
    Ok(())
}
