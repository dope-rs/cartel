use cartel_pg::api::traits::Stream as _;
use cartel_pg::api::tx::Builder;
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::{num::NonZero, pin::pin, time::Duration};

use cartel_pg::{
    api::{
        results::group::{Outcome, Position},
        tx::FinishError,
    },
    port,
    port::config,
    reply,
};
use common::{
    port::{Queries, Reply},
    postgres::{
        Error, Frame,
        group::{self, COMMAND_ERROR},
        read_empty,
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
fn deadline_keeps_results() {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            Database::complete(socket, 3, b"retained")?;
            socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
            socket.write_all(startup::IDLE)?;
            socket.write_all(&Frame::new(b'A', b"\0\0\0\x01group\0settled\0").encode())?;
            socket.read_closed()
        },
        |server| {
            let config: config::Config = Queries::try_groups(
                NonZero::new(3).expect("records"),
                NonZero::new(256).expect("bytes"),
            )
            .expect("bounded group config");
            let config: config::Config =
                config::Config::with_window(config.capacities(), Positive::from_millis::<50>())
                    .and_then(|timed| timed.with_groups(config.groups().expect("group limits")))
                    .expect("bounded group deadline");
            let plan = port::Port::<Database>::plan(Queries::try_config().expect("credentials"), config);
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = runtime.root_client();
                runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
                let mut out = MaybeUninit::uninit();
                let mut group = pin!(Task::new(client.run_group::<TextQuery, _, _, 3>([(); 3], &mut out)));
                assert!(runtime.drive(fibers::TEST.poll_once(group.as_mut())).expect("admission driver").is_none());
                let marker = runtime.drive(client.next()).expect("notification driver").ok().expect("Sync marker");
                assert_eq!(marker.payload(), "settled");
                fibers::TEST.try_pause(runtime, Duration::from_millis(50)).expect("group deadline driver");
                let failure = runtime.drive(group.as_mut()).expect("group driver").err().expect("expired group");
                assert!(matches!(failure.sync(), Some(Ok(()))));
                assert!(matches!([0, 1, 2].map(|i| failure.outcome(i).expect("command")), [Outcome::Completed(row), Outcome::Server, Outcome::Skipped] if row.decode().expect("completed row").lease == 3));
                assert_eq!(failure.diagnostic(1).expect("command error").code().as_str(), "23505");
                assert!(matches!(failure.cause(), Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(elapsed))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
            }).map_err(topology::diagnostic).expect("PostgreSQL topology");
            server
                .finish()
                .expect("group peer execution")
                .expect("group peer protocol");
        },
    )
    .expect("group peer");
}

#[test]
fn rows_outlive_group() {
    use common::postgres::startup::Request;
    use dope::core::driver::route::table::conn::Capacity;
    use dope::core::executor::task::Join;

    let plan = port::Port::<Database>::plan(
        Queries::try_config().expect("credentials"),
        Queries::try_groups(
            NonZero::new(3).expect("records"),
            NonZero::new(256).expect("bytes"),
        )
        .expect("bounded group config"),
    );
    let peer = topology::Peer::try_bind(Capacity::fixed::<1>()).expect("peer listener");
    let result = peer.try_run(plan, Duration::from_secs(1), |runtime| {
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
                    assert!(io.write_all(group::CATALOG_READY).await.is_ok());
                    client.wait_ready().await.ok().expect("ready PostgreSQL");
                    io
                }),
            )
            .expect("startup driver");
        let mut stream = client.run_stream::<TextQuery, _, _>(());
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
                    Request::Sync.try_read(&mut io).await.expect("extended query Sync");
                    assert!(io.write_all(Database::DETACHED_RESPONSES[0]).await.is_ok());
                    drop(stream);
                    assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                    Request::Sync.try_read(&mut io).await.expect("extended query Sync");
                    assert!(io.write_all(group::ROWS_COMPLETED).await.is_ok());
                    let marker = client.next().await.ok().expect("completion marker");
                    assert_eq!(marker.channel(), "group");
                    assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(io.write_all(startup::IDLE).await.is_ok());
                    let rows = group.as_mut().await.ok().expect("completed group");
                    (rows, io)
                }),
            )
            .expect("group driver");
        let peer = &mut io;
        let exchange = dope_fiber::fiber!('_ => async move {
            Request::Sync.try_read(peer).await.expect("extended query Sync");
            assert!(peer.write_all(group::NEXT_ROW).await.is_ok());
        });
        let mut later = MaybeUninit::uninit();
        let (next, ()) = fibers::TEST
            .try_run(
                runtime,
                Join::new(
                    client.run_group::<TextQuery, _, _, 1>([()], &mut later),
                    exchange,
                ),
            )
            .expect("next group driver");
        let next = next.ok().expect("active group owner released");
        assert_eq!(rows[0].decode().expect("retained first").name, "first");
        assert_eq!(rows[1].decode().expect("retained second").lease, 7);
        assert_eq!(next[0].decode().expect("next row").lease, 11);
    });
    let reports = result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("peer session");
    assert!(reports.events().expect("native reclamation").is_empty());
}

#[test]
fn errors_survive_finish() {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            socket.write_all(&Frame::new(b'C', b"BEGIN\0").encode())?;
            socket.write_all(&Frame::new(b'Z', b"T").encode())?;
            read_empty(socket, b'S')?;
            Database::complete(socket, 3, b"retained")?;
            socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
            socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?;
            socket.write_all(&Frame::new(b'Z', b"E").encode())?;
            read_empty(socket, b'S')?;
            socket.write_all(&Frame::new(b'C', b"ROLLBACK\0").encode())?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("credentials"),
                Queries::try_groups(
                    NonZero::new(3).expect("records"),
                    NonZero::new(256).expect("bytes"),
                )
                .expect("bounded group config"),
            );
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = runtime.root_client();
                runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
                let tx = runtime.drive(Builder::new(client).begin()).expect("begin driver").ok().expect("transaction");
                let mut out = MaybeUninit::uninit();
                let outcome = runtime.drive(tx.query().run_group::<TextQuery, _, _, 3>([(); 3], &mut out)).expect("group driver");
                let result = runtime.drive(tx.finish(outcome)).expect("finish driver");
                let error = result.err().expect("group failure");
                let failure = match error {
                    FinishError::Operation(failure) => Ok(failure),
                    FinishError::Commit(error) | FinishError::Rollback { rollback: error, .. } => Err(error),
                };
                let failure = failure
                    .map_err(|error| format!("{:?}", Reply::from(&error)))
                    .expect("rolled back group failure");
                assert!(matches!(failure.sync(), Some(Ok(()))));
                assert!(matches!([0, 1, 2].map(|i| failure.outcome(i).expect("command")), [Outcome::Completed(row), Outcome::Server, Outcome::Skipped] if row.decode().expect("retained row").name == "retained"));
                let details: Vec<_> = failure.diagnostics().iter().map(|entry| (entry.position, entry.fields.code().as_str(), entry.fields.message())).collect();
                assert_eq!(details, [(Position::Command(1), "23505", "duplicate"), (Position::Recovery, "XX000", "recovery")]);
            }).map_err(topology::diagnostic).expect("PostgreSQL topology");
            server
                .finish()
                .expect("group peer execution")
                .expect("group peer protocol");
        },
    )
    .expect("group peer");
}

#[test]
fn sync_keeps_commands() {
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
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("credentials"),
                Queries::try_groups(
                    NonZero::new(3).expect("records"),
                    NonZero::new(256).expect("bytes"),
                )
                .expect("bounded group config"),
            );
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = runtime.root_client();
                runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
                let mut out = MaybeUninit::uninit();
                let failure = runtime.drive(client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out)).expect("group driver").err().expect("late Sync failure");
                assert!(matches!(failure.sync(), Some(Ok(()))));
                assert!(matches!([0, 1].map(|i| failure.outcome(i).expect("command")), [Outcome::Completed(first), Outcome::Completed(second)] if first.decode().expect("first row").lease == 3 && second.decode().expect("second row").lease == 7));
                let detail = failure.diagnostics().iter().next().expect("Sync diagnostic");
                assert_eq!((detail.position, detail.fields.code().as_str()), (Position::Sync, "23505"));
            }).map_err(topology::diagnostic).expect("PostgreSQL topology");
            server
                .finish()
                .expect("group peer execution")
                .expect("group peer protocol");
        },
    )
    .expect("group peer");
}

#[test]
fn classify_error_scope() {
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
                let plan = port::Port::<Database>::plan(
                    Queries::try_config().expect("credentials"),
                    Queries::try_groups(
                        NonZero::new(3).expect("records"),
                        NonZero::new(256).expect("bytes"),
                    )
                    .expect("bounded group config"),
                );
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive(client.wait_ready())
                        .expect("ready driver")
                        .ok()
                        .expect("ready PostgreSQL");
                    let mut out = MaybeUninit::uninit();
                    let failure = runtime
                        .drive(client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out))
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
                })
                .map_err(topology::diagnostic)
                .expect("PostgreSQL topology");
                server
                    .finish()
                    .expect("group peer execution")
                    .expect("group peer protocol");
            },
        )
        .expect("group peer");
    }
}

#[test]
fn capacity_keeps_error() {
    for records in [true, false] {
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
                socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?;
                socket.read_closed()
            },
            |server| {
                let (count, bytes) = if records {
                    (1, 256)
                } else {
                    (3, COMMAND_ERROR.len())
                };
                let plan = port::Port::<Database>::plan(
                    Queries::try_config().expect("credentials"),
                    Queries::try_groups(
                        NonZero::new(count).expect("records"),
                        NonZero::new(bytes).expect("bytes"),
                    )
                    .expect("bounded group config"),
                );
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive(client.wait_ready())
                        .expect("ready driver")
                        .ok()
                        .expect("ready PostgreSQL");
                    let mut out = MaybeUninit::uninit();
                    let failure = runtime
                        .drive(client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out))
                        .expect("group driver")
                        .err()
                        .expect("diagnostic capacity failure");
                    assert_eq!(failure.diagnostics().len(), 1);
                    let first = failure.diagnostic(0).expect("first diagnostic");
                    assert_eq!(
                        (first.code().as_str(), first.message()),
                        ("23505", "duplicate")
                    );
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
                })
                .map_err(topology::diagnostic)
                .expect("PostgreSQL topology");
                server
                    .finish()
                    .expect("group peer execution")
                    .expect("group peer protocol");
            },
        )
        .expect("group peer");
    }
}
