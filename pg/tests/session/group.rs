use crate::common::Probe as _;
use cartel_pg::api::Client;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::schema::TypedQuery as _;
use dope_fiber::{session::Drive as _, task::Task};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::{num::NonZero, pin::pin, time::Duration};

use crate::common::{
    external::runtime::Operation,
    port::{Queries, Reply, assert_pending, try_drive},
    postgres::{
        Error, Frame,
        group::{self, COMMAND_ERROR},
        read_empty, retire,
        startup::{self, Stream as _},
    },
    topology,
    wire::checked::{Database, TextQuery},
};
use cartel_pg::{
    api::results::group::{Outcome, Position},
    port::{Configured, config::DEFAULT_OPERATION_WINDOW},
    reply,
    sql::FinishError,
};
use dope::manifold::timing::Throughput;
use dope_test::{harness::peer::TcpScript, turn};
use o3::{base::time::Positive, mem::slot::Vacant};

const RECOVERY_ERROR: &[u8] = b"SERROR\0VERROR\0CXX000\0Mrecovery\0\0";

#[test]
fn group_errors() -> Result<(), topology::Failure> {
    use End::{Deadline, Rollback};
    use Outcome::{Completed, Server, Skipped, Unobserved};

    enum End {
        Deadline(bool),
        Rollback,
    }

    for end in [Deadline(true), Deadline(false), Rollback] {
        let (settled, window) = match end {
            Deadline(idle) => (idle, Positive::from_millis::<50>()),
            Rollback => (true, DEFAULT_OPERATION_WINDOW),
        };
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                if let Rollback = end {
                    socket.write_all(retire::BEGUN)?;
                    read_empty(socket, b'S')?;
                }
                Database::complete(socket, 3, b"retained")?;
                socket.write_all(&Frame::new(b'E', COMMAND_ERROR).encode())?;
                if let Deadline(idle) = end {
                    if idle {
                        socket.write_all(startup::IDLE)?;
                    }
                    socket.notify(&[(1, "group", "settled")])?;
                } else {
                    socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?;
                    socket.write_all(&Frame::new(b'Z', b"E").encode())?;
                    socket.sync(retire::ROLLED_BACK)?;
                    socket.sync(group::NEXT_ROW)?;
                }
                socket.read_closed()
            },
            |server| -> Result<(), topology::Failure> {
                let plan = Queries::try_groups::<Database>(Queries::GROUPS, window)
                    .expect("bounded group config");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let out = &mut MaybeUninit::uninit();
                    let failure = if let Deadline(_) = end {
                        let run = client.run_group::<TextQuery, _, _, 3>([(); 3], out);
                        let mut group = pin!(Task::new(run));
                        assert_pending(runtime, group.as_mut());
                        let marker = try_drive(runtime, client.next()).expect("Sync marker");
                        assert_eq!(marker.payload(), "settled");
                        turn::TEST.try_pause(runtime, Duration::from_millis(50)).expect("deadline");
                        runtime.drive((), group.as_mut()).expect("group driver").err().expect("expired group")
                    } else {
                        let run = dope_fiber::fiber!('_ => async move {
                            let tx = client.begin().await.map_err(Operation::from).expect("transaction");
                            let outcome = Client::from(&tx).run_group::<TextQuery, _, _, 3>([(); 3], out).await;
                            tx.finish(outcome).await
                        });
                        match runtime.drive((), run).expect("transaction driver").err().expect("group failure") {
                            FinishError::Operation(failure) => failure,
                            FinishError::Commit(error) | FinishError::Rollback { rollback: error, .. } =>
                                panic!("group rollback: {:?}", Reply::from(&error)),
                        }
                    };
                    assert_eq!(failure.sync().map(Result::is_ok), settled.then_some(true));
                    let outcomes = {
                        let mut steps = failure.outcomes();
                        [(); 3].map(|()| steps.next().expect("command"))
                    };
                    let [Completed(row), Server, tail] = outcomes else { panic!("partial group") };
                    let row = row.decode().expect("completed row");
                    assert_eq!((row.lease, row.name), (3, "retained"));
                    assert!(matches!((settled, tail), (true, Skipped) | (false, Unobserved)));
                    if let Deadline(_) = end {
                        let detail = failure.diagnostics().iter().next().expect("command error");
                        assert_eq!((detail.position, detail.fields.code.as_str()), (Position::Command(1), "23505"));
                        assert!(matches!(failure.cause(), Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(elapsed))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
                        return;
                    }
                    assert!(failure.cause().is_none());
                    assert!(failure.diagnostics().iter().map(|entry| (
                        entry.position, entry.fields.code.as_str(), entry.fields.message
                    )).eq([(Position::Command(1), "23505", "duplicate"), (Position::Recovery, "XX000", "recovery")]));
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
    use crate::common::postgres::startup::Request;
    use dope::core::driver::route::table::conn::Capacity;
    use dope_fiber::task::Join;

    let plan =
        Queries::try_groups::<Configured<Database>>(Queries::GROUPS, DEFAULT_OPERATION_WINDOW)
            .expect("bounded group config");
    let peer = topology::Peer::try_bind(Capacity::fixed::<1>()).expect("peer listener");
    peer.try_run(plan, Duration::from_secs(1), |runtime| {
        let peer = runtime.inspect().listener().handle();
        let client = runtime.client(topology::App::connector);
        let mut io = turn::TEST
            .try_run(
                runtime,
                dope_fiber::fiber!('_ => async move {
                    let io = Request::try_accept(peer, group::CATALOG_READY).await.ok().expect("peer handshake");
                    client.wait_ready().await.map_err(Operation::from).expect("ready PostgreSQL");
                    io
                }),
            )
            .expect("startup driver");
        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
        let mut out = MaybeUninit::uninit();
        let mut group = pin!(Task::new(
            client.run_group::<TextQuery, _, _, _>([(); 2], &mut out)
        ));
        let (rows, mut io) = turn::TEST
            .try_run(
                runtime,
                dope_fiber::fiber!('_ => async move {
                    assert!(turn::TEST.poll_once(stream.next()).await.is_none());
                    assert!(turn::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(Request::Sync.try_reply(&mut io, Database::DETACHED_RESPONSES[0]).await.is_ok());
                    drop(stream);
                    assert!(turn::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(Request::Sync.try_reply(&mut io, group::ROWS_COMPLETED).await.is_ok());
                    let marker = client.next().await.map_err(Operation::from).expect("completion marker");
                    assert_eq!(marker.channel(), "group");
                    assert!(turn::TEST.poll_once(group.as_mut()).await.is_none());
                    assert!(io.write_all(startup::IDLE).await.is_ok());
                    let rows = group.as_mut().await.ok().expect("completed group");
                    (rows, io)
                }),
            )
            .expect("group driver");
        let exchange = Request::Sync.try_reply(&mut io, group::NEXT_ROW);
        let mut later = MaybeUninit::uninit();
        let (next, sent) = turn::TEST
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
fn missing_keeps_rows() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            Database::complete(socket, 3, b"first")?;
            socket.write_all(&Frame::new(b'2', &[]).encode())?;
            socket.write_all(&Frame::new(b'C', b"SELECT 0\0").encode())?;
            Database::complete(socket, 7, b"last")?;
            socket.write_all(startup::IDLE)?;
            read_empty(socket, b'S')?;
            Database::complete(socket, 11, b"next")?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = Queries::try_groups::<Database>(Queries::MIN_GROUPS, DEFAULT_OPERATION_WINDOW)
                .expect("group config");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let single = &mut MaybeUninit::uninit();
                let denied = &mut MaybeUninit::uninit();
                let out = &mut MaybeUninit::uninit();
                let moved = &mut MaybeUninit::uninit();
                runtime.drive((), dope_fiber::fiber!('_ => async move {
                    let pending = client.run_group::<TextQuery, _, _, 1>([()], single);
                    let refused = client.run_group::<TextQuery, _, _, 1>([()], denied).await;
                    assert!(matches!(refused, Err(group) if
                        matches!(group.cause(), Some(reply::Error::Driver(cartel_pg::Error::GroupOwnerCapacity)))
                        && group.sync().is_none()
                        && group.outcomes().map(|step| matches!(step, Outcome::Unobserved)).eq([true])));
                    drop(pending);
                    let group = client.run_group::<TextQuery, _, _, 3>([(); 3], out).await
                        .err().expect("missing row");
                    let failure = group.transfer(Vacant::new(moved));
                    let next = client.run_group::<TextQuery, _, _, 1>([()], single).await
                        .ok().expect("next group");
                    assert_eq!(next[0].decode().expect("next row").lease, 11);
                    assert!(matches!(failure.sync(), Some(Ok(()))));
                    assert!(failure.diagnostics().is_empty());
                    assert!(failure.cause().is_none());
                    let mut steps = failure.outcomes();
                    assert!(matches!([(); 3].map(|()| steps.next().expect("command")), [
                        Outcome::Completed(first),
                        Outcome::Failed(error),
                        Outcome::Completed(last),
                    ] if matches!(error.kind(), reply::Kind::Driver(cartel_pg::Error::NotFound))
                        && first.decode().expect("first row").lease == 3
                        && last.decode().expect("last row").lease == 7));
                })).expect("group driver");
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("group peer")
}

#[test]
fn group_diagnostics() -> Result<(), topology::Failure> {
    use Outcome::{Completed, Interrupted, Server, Skipped};
    use cartel_pg::Error::{GroupDiagnosticBytes, GroupDiagnosticRecords};
    enum Case {
        Sync,
        Scope(&'static [u8], bool, Position),
        Records,
        Bytes,
    }
    use Case::{Bytes, Records, Scope, Sync};
    let scopes = group::SCOPES.map(|(fields, ready, position)| Scope(fields, ready, position));
    for case in [Sync, Records, Bytes].into_iter().chain(scopes) {
        TcpScript::with(
            |socket| {
                Database::begin(socket)?;
                if let Sync = case {
                    for (id, name) in [(3, b"first".as_slice()), (7, b"second".as_slice())] {
                        socket.write_all(&Frame::new(b'2', &[]).encode())?;
                        socket.write_all(&Frame::new(b'D', &Database::text(id, name)).encode())?;
                        for tail in 0..16 {
                            let row = Database::text(id * 100 + tail, b"tail");
                            socket.write_all(&Frame::new(b'D', &row).encode())?;
                        }
                        socket.write_all(&Frame::new(b'C', b"SELECT 17\0").encode())?;
                    }
                }
                let fields = if let Scope(fields, ..) = case {
                    fields
                } else {
                    COMMAND_ERROR
                };
                socket.write_all(&Frame::new(b'E', fields).encode())?;
                match case {
                    Sync | Scope(_, true, _) => socket.write_all(startup::IDLE)?,
                    Scope(_, false, _) => {
                        return socket.shutdown(Shutdown::Both).map_err(Error::Io);
                    }
                    Records | Bytes => {
                        socket.write_all(&Frame::new(b'E', RECOVERY_ERROR).encode())?
                    }
                }
                socket.read_closed()
            },
            |server| {
                let mut limits = Queries::GROUPS;
                match case {
                    Records => limits.records = NonZero::<usize>::MIN,
                    Bytes => limits.bytes = NonZero::new(COMMAND_ERROR.len()).expect("bytes"),
                    Sync | Scope(..) => {}
                }
                let plan = Queries::try_groups::<Database>(limits, DEFAULT_OPERATION_WINDOW)
                    .expect("bounded group config");
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut out = MaybeUninit::uninit();
                    let group = client.run_group::<TextQuery, _, _, 2>([(); 2], &mut out);
                    let failure = runtime
                        .drive((), group)
                        .expect("group driver")
                        .err()
                        .expect("failure");
                    let mut steps = failure.outcomes();
                    let outcomes = [(); 2].map(|()| steps.next().expect("command"));
                    let sync = failure.sync().expect("Sync result");
                    match case {
                        Sync => {
                            assert!(sync.is_ok());
                            assert!(matches!(outcomes, [Completed(first), Completed(second)]
                                if first.decode().expect("first row").lease == 3
                                && second.decode().expect("second row").lease == 7));
                            let detail = failure
                                .diagnostics()
                                .iter()
                                .next()
                                .expect("Sync diagnostic");
                            assert_eq!(
                                (detail.position, detail.fields.code.as_str()),
                                (Position::Sync, "23505")
                            );
                        }
                        Scope(_, ready, position) => {
                            let detail = failure.diagnostics().iter().next().expect("diagnostic");
                            assert_eq!(detail.position, position);
                            assert_eq!(sync.is_ok(), ready);
                            assert!(matches!(
                                (ready, outcomes),
                                (true, [Server, Skipped])
                                    | (false, [Interrupted(_), Interrupted(_)])
                            ));
                        }
                        Records | Bytes => {
                            let mut details = failure.diagnostics().iter();
                            assert_eq!(details.len(), 1);
                            let first = details.next().expect("first diagnostic");
                            assert_eq!(first.position, Position::Command(0));
                            assert_eq!(
                                (first.fields.code.as_str(), first.fields.message),
                                ("23505", "duplicate")
                            );
                            assert!(matches!(outcomes, [Server, Interrupted(_)]));
                            assert!(match (&case, sync) {
                                (
                                    Records,
                                    Err(reply::Error::Driver(GroupDiagnosticRecords { capacity })),
                                ) => capacity.get() == 1,
                                (Bytes, Err(reply::Error::Driver(GroupDiagnosticBytes(_)))) => true,
                                _ => false,
                            });
                        }
                    }
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("group peer")?;
    }
    Ok(())
}
