use crate::common::{Probe as _, topology};
use cartel_pg::api::traits::Stream as _;
use cartel_pg::reply::{self, owned};
use cartel_pg::schema::TypedQuery as _;
use common::postgres::{Error, Frame, SettleError, accept, read_empty, startup::Stream as _};
use common::wire::checked::Database;
use common::{
    external::runtime::Operation,
    port::{Empty, Queries, try_drive, try_plan},
};
use dope::{
    core::{
        Backend, Errno,
        dope_sys::io::poll::{Entry, Poll as _},
    },
    manifold::timing::Throughput,
};
use dope_fiber::{session::Drive as _, task::PollFn};
use dope_test::alloc::Tracker;
use dope_test::{
    harness::peer::{AcceptScript, TcpScript},
    turn,
};
use std::time::Duration;
use std::{os::fd::AsFd as _, task::Poll};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn startup_closes_live() -> Result<(), topology::Failure> {
    use common::{postgres::startup, wire::queries::DIAGNOSTIC};
    TcpScript::with(
        |socket| {
            startup::read(socket)?;
            socket.write_all(&Frame::batch([
                Frame::new(b'E', DIAGNOSTIC),
                Frame::new(b'R', &[0; 4]),
                Frame::new(b'Z', b"I"),
            ]))?;
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Empty>(Queries::REPLY_CAPACITY).expect("port configuration");
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = runtime.root_client();
                let first = runtime
                    .drive((), client.wait_ready())
                    .expect("startup driver")
                    .err()
                    .expect("startup rejected");
                let fields = first.as_server().expect("startup server error").primary();
                assert_eq!(
                    (fields.code.as_str(), fields.message),
                    ("23505", "duplicate key")
                );
                let text = format!("{:?}", first.kind());
                assert!(text.contains("\"23505\"") && text.contains("\"duplicate key\""));

                runtime
                    .drive((), PollFn::new(|context| {
                        let mut entry = [Entry::readable(server.completion().as_fd())];
                        match Backend::wait::<_, Errno>(&mut entry, 0) {
                            Ok(events) if events.count() != 0 => Poll::Ready(Ok(())),
                            Ok(_) => {
                                context.wake();
                                Poll::Pending
                            }
                            Err(error) => Poll::Ready(Err(error)),
                        }
                    }))
                    .expect("close driver")
                    .expect("peer observes EOF before application teardown");

                let next = runtime
                    .drive((), client.wait_ready())
                    .expect("startup driver");
                assert!(
                    matches!(&next, Err(error) if error.as_server().is_some_and(|server| server.primary() == fields)),
                    "startup must retain the server error: {:?}", next.as_ref().map_err(reply::Error::kind)
                );
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("startup peer")
}

#[test]
fn request_errors() -> Result<(), topology::Failure> {
    for (frame, expected) in accept::REPLIES {
        let (reply, alloc) = TcpScript::with(
            move |socket| {
                socket.prepare()?;
                Database::begin(socket)?;
                socket.write_all(&Frame::batch([frame, Frame::new(b'Z', b"I")]))?;
                socket.read_closed()
            },
            |server| {
                let plan = try_plan::<Empty>(Queries::REPLY_CAPACITY).expect("test configuration");
                let result =
                    topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                        let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                        let response = runtime
                            .drive((), client.command("SELECT 1"))
                            .expect("runtime");
                        Tracker::count(|| {
                            response
                                .err()
                                .expect("query must be rejected")
                                .try_own()
                                .map_err(|(_, cause)| cause)
                                .expect("escape server reply")
                        })
                    })?;
                server.finish()??;
                Ok::<_, topology::Failure>(result)
            },
        )
        .expect("reply peer")?;
        match expected {
            Some(expected) => {
                let actual = match &reply {
                    owned::Error::Driver(cartel_pg::Error::Protocol(reason)) => Some(reason),
                    _ => None,
                }
                .expect("invalid response must preserve its protocol reason");
                match expected {
                    accept::Rejection::Protocol(reason) => assert_eq!(*actual, reason),
                    accept::Rejection::Debug(error) => assert_eq!(format!("{actual:?}"), error),
                }
                assert_eq!(alloc, 0, "driver errors must not allocate while escaping");
            }
            None => {
                assert_eq!(
                    alloc, 0,
                    "unique resident escape transfers without allocation"
                );
                let owned::Error::Server(error) = &reply else {
                    panic!("server ErrorResponse");
                };
                let fields = error.fields();
                assert_eq!(fields.severity, "ERROR");
                assert_eq!(fields.code.as_str(), "23505");
                assert!(!fields.code.is_transient());
                assert_eq!(fields.message, "duplicate key");
                let ctx = fields.context();
                assert_eq!(ctx.detail, Some("row already exists"));
                assert_eq!(ctx.hint, Some("use another key"));
                assert_eq!(ctx.position.map(|value| value.get()), Some(42));
                assert_eq!(ctx.inner_position.map(|value| value.get()), Some(7));
                assert_eq!(ctx.inner_query, Some("SELECT 1"));
                assert_eq!(ctx.location, Some("constraint check"));
                assert_eq!(ctx.origin.schema, Some("public"));
                assert_eq!(ctx.origin.table, Some("users"));
                assert_eq!(ctx.origin.column, Some("id"));
                assert_eq!(ctx.origin.data_type, Some("int8"));
                assert_eq!(ctx.origin.constraint, Some("users_pkey"));
                assert_eq!(ctx.origin.file, Some("nbtinsert.c"));
                assert_eq!(ctx.origin.line.map(|value| value.get()), Some(u32::MAX));
                assert_eq!(ctx.origin.routine, Some("_bt_check_unique"));
            }
        }
    }
    Ok(())
}

#[test]
fn row_failures() -> Result<(), topology::Failure> {
    use cartel_pg::{Error::ResponseRetention, api::results::Row, reply::Error::Driver};
    use common::wire::checked::TextQuery;
    use dope::core::driver::settings::Receive;
    use o3::buffer::{
        hold::Error::{Account, Resident},
        resident::AllocError,
        storage::provided::account::Cause,
    };
    use std::convert::Infallible;

    let small = Database::text(1, &[b'a'; 32]);
    let copy = Database::text(2, b"copy");
    let large = Database::text(3, &[b'z'; 4096]);
    AcceptScript::with(
        |peer| {
            for rows in [&[&small, &copy, &copy][..], &[&large], &[&large, &small]] {
                let socket = peer.accept()?;
                socket.prepare()?;
                Database::start(&socket)?;
                for row in rows {
                    socket.sync(&Frame::batch([
                        Frame::new(b'2', &[]),
                        Frame::new(b'D', row),
                        Frame::new(b'C', b"SELECT 1\0"),
                        Frame::new(b'Z', b"I"),
                    ]))?;
                }
                socket.read_closed()?;
            }
            Ok::<_, Error>(())
        },
        |server| {
            let mut caps = Database::CAPACITY;
            caps.inflight = 2;
            caps.requests.frames = 2;
            caps.responses.items = 2;
            caps.responses.bytes = small.len() + large.len();
            caps.responses.frame_bytes = large.len() + Frame::header(b'D', 0).len();
            let plan = try_plan::<Database>(caps).expect("two rows");
            let mut scope = topology::Scope::<_, Infallible>::default();
            scope.receive = Receive::fixed::<2, 4160>();
            scope
                .session::<false, _, _>(plan, server.addr(), (1, 1_000), Throughput, |app, _| {
                    let mut query = || {
                        let client = Queries::try_ready(app).expect("ready");
                        app.drive((), client.run_first::<TextQuery, _, _, Row<'_, '_, _>>(()))
                            .expect("query driver")
                    };
                    let held = query().map_err(Operation::from).expect("last registration");
                    let (row, count) = Tracker::count(&mut query);
                    assert_eq!(count, 1);
                    assert_eq!(
                        row.map_err(Operation::from)
                            .expect("fallback")
                            .decode()
                            .expect("copied")
                            .name,
                        "copy"
                    );
                    assert!(matches!(
                        Tracker::fail_after(0, &mut query),
                        Err(Driver(ResponseRetention(Resident(AllocError::Exhausted(
                            _
                        )))))
                    ));
                    assert!(matches!(
                        query(),
                        Err(Driver(ResponseRetention(Account(Cause::Exhausted {
                            count: 1,
                            limit: 1
                        }))))
                    ));
                    assert_eq!(held.decode().expect("still held").lease, 1);
                    drop(held);
                    let big = query().map_err(Operation::from).expect("returned bytes");
                    let last = query().map_err(Operation::from).expect("returned row");
                    assert_eq!(big.decode().expect("large").name.len(), 4096);
                    assert_eq!(last.decode().expect("small").lease, 1);
                    Ok(())
                })
                .map_err(|cause| topology::describe("registration", cause))?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("retention peer")
}

#[test]
fn keeps_pending_errors() -> Result<(), topology::Failure> {
    for (detail, buffered, expected) in [
        (
            b"SFATAL\0VFATAL\0C57P01\0Mclosed\0\0".as_slice(),
            true,
            None,
        ),
        (
            b"Mclosed\0C57P01\0SFATAL\0\0".as_slice(),
            false,
            Some(("FATAL", "57P01", true)),
        ),
        (
            b"Slocal\0Mclosed\0CXX000\0VPANIC\0Doptional\0\0".as_slice(),
            true,
            Some(("PANIC", "XX000", false)),
        ),
    ] {
        pending_diagnostic(detail, buffered, expected)?;
    }
    Ok(())
}

fn pending_diagnostic(
    detail: &[u8],
    buffered: bool,
    expected: Option<(&str, &str, bool)>,
) -> Result<(), topology::Failure> {
    use cartel_pg::sql::Cursor as _;
    use common::wire::checked::TextQuery;

    AcceptScript::with(
        move |listener| {
            let socket = listener
                .accept_in(Some(Duration::from_secs(1)))
                .map_err(SettleError::Connect)?;
            socket
                .prepare()
                .map_err(Error::Io)
                .map_err(SettleError::Startup)?;
            Database::start(&socket).map_err(SettleError::Startup)?;
            read_empty(&socket, b'S').map_err(SettleError::Command)?;
            if buffered {
                socket
                    .write_all(&Frame::new(b'D', &Database::text(1, b"retained")).encode())
                    .map_err(Error::Io)
                    .map_err(SettleError::Command)?;
            }
            socket
                .write_all(&Frame::batch([
                    Frame::new(b'E', detail),
                    Frame::new(b'A', b"\0\0\0\x01late\0payload\0"),
                    Frame::new(b'Z', b"I"),
                ]))
                .map_err(Error::Io)
                .map_err(SettleError::Command)?;
            socket.read_closed().map_err(SettleError::Close)?;
            drop(socket);
            if expected.is_none() {
                let next = listener
                    .accept_in(Some(Duration::from_secs(1)))
                    .map_err(SettleError::Reconnect)?;
                next.prepare()
                    .map_err(Error::Io)
                    .map_err(SettleError::Restart)?;
                Database::serve(
                    &next,
                    [[
                        Database::text(2, b"replacement"),
                        Database::text(3, b"next"),
                    ]],
                )
                .map_err(SettleError::Command)?;
                next.read_closed().map_err(SettleError::Stop)?;
            }
            Ok::<_, SettleError>(())
        },
        |server| {
            let mut caps = Queries::REPLY_CAPACITY;
            caps.inflight = 1;
            caps.responses.items = 1;
            caps.notifications.bytes = 1;
            let plan = try_plan::<Database>(caps).expect("one retained value");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut rows = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                if buffered {
                    let row = try_drive(runtime, rows.next())
                        .expect("row driver")
                        .expect("retained row");
                    turn::TEST
                        .try_run(
                            runtime,
                            PollFn::new(|context| {
                                if client.live_count() != 0 {
                                    context.wake();
                                    Poll::Pending
                                } else {
                                    Poll::Ready(())
                                }
                            }),
                        )
                        .expect("fatal removes connection while row holds reply credit");
                    assert_eq!(row.decode().expect("retained payload").name, "retained");
                    if expected.is_none() {
                        drop(rows);
                        drop(row);
                        turn::TEST
                            .try_run(runtime, client.wait_ready())
                            .expect("replacement driver")
                            .map_err(Operation::from).expect("replacement PostgreSQL");
                        let mut rows = TextQuery::cursor(client, ());
                        for expected in [(2, "replacement"), (3, "next")] {
                            let row = try_drive(runtime, rows.next())
                                .expect("reused reply entry")
                                .expect("replacement row");
                            assert_eq!((row.lease, row.name), expected);
                        }
                        try_drive(runtime, rows.finish()).expect("ready");
                        assert_eq!(client.dropped(), 0);
                        return;
                    }
                }
                let error = runtime
                    .drive((), rows.next())
                    .expect("failure driver")
                    .err().expect("fatal diagnostic");
                let kind = error.kind();
                assert!(
                    matches!(kind, reply::Kind::Server(fields)
                            if fields.message == "closed"
                                && Some((fields.severity, fields.code.as_str(), fields.code.is_transient())) == expected),
                    "unexpected fatal diagnostic {kind:?}"
                );
                assert!(client.live_count() == 0);
                assert_eq!(client.dropped(), 0);
            })?;
            server
                .finish()
                .expect("fatal peer")
                .expect("fatal protocol");
            Ok(())
        },
    )
    .expect("fatal peer startup")
}

#[test]
fn row_pressure() -> Result<(), topology::Failure> {
    use cartel_pg::api::ExtractAll;
    use common::{port::assert_pending, wire::checked::TextQuery};
    use dope::core::driver::settings::Receive;
    use std::convert::Infallible;
    use std::mem::replace;

    let body = Database::text(3, &[b'a'; 110]);
    let single = Database::text(7, b"pending");
    let batch = Frame::batch([
        Frame::new(b'2', &[]),
        Frame::new(b'D', &body),
        Frame::new(b'D', &body),
        Frame::new(b'C', b"SELECT 2\0"),
        Frame::new(b'Z', b"I"),
    ]);
    TcpScript::with(
        |socket| {
            Database::start(socket)?;
            for id in 1..=2 {
                socket.sync(&batch)?;
                socket.sync(&Frame::batch([
                    Frame::new(b'2', &[]),
                    Frame::new(b'D', &single),
                    Frame::new(b'C', b"SELECT 1\0"),
                    Frame::new(b'Z', b"I"),
                    Frame::new(b'A', &[0, 0, 0, id, b'q', 0, 0]),
                ]))?;
            }
            socket.sync(&batch)?;
            socket.read_closed()
        },
        |server| {
            let header = Frame::header(b'D', 0).len();
            let bytes = 2 * body.len();
            let mut caps = Queries::CAPACITY;
            caps.responses.bytes = bytes;
            caps.responses.frame_bytes = bytes + header;
            let plan = try_plan::<Database>(caps).expect("two values");
            let mut scope = topology::Scope::<_, Infallible>::default();
            scope.receive = Receive::fixed::<2, 4160>();
            scope
                .session::<false, _, _>(plan, server.addr(), (1, 1_000), Throughput, |app, _| {
                    let client = Queries::try_ready(app).expect("ready");
                    let query =
                        || TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ());
                    let trace = Tracker::begin();
                    for id in 1..=2 {
                        let (rows, heap) =
                            Tracker::measure(|| try_drive(app, query()).expect("batch"));
                        let usage = rows.usage();
                        assert_eq!((usage.values(), usage.bytes().get()), (2, bytes));
                        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                        let mut wait = Tracker::begin();
                        assert_pending(app, stream.next());
                        let copy = turn::TEST
                            .try_run(
                                app,
                                PollFn::new(|cx| {
                                    let seen = replace(&mut wait, Tracker::begin()).finish();
                                    if seen.allocations == 0 {
                                        cx.wake();
                                        Poll::Pending
                                    } else {
                                        Poll::Ready(seen)
                                    }
                                }),
                            )
                            .expect("retained pending row");
                        assert_eq!(copy.allocations, 1);
                        let owner = copy.allocated_bytes - single.len();
                        assert!(matches!(heap[0], 1 | 2));
                        assert_eq!(heap[1], bytes + 2 * header + heap[0] * owner);
                        assert_pending(app, stream.next());
                        assert_pending(app, client.next());
                        if id == 1 {
                            drop(stream);
                        } else {
                            drop(rows);
                            let row = try_drive(app, stream.next()).expect("resume").expect("row");
                            assert_eq!(row.decode().expect("retained").lease, 7);
                            drop(row);
                            assert!(try_drive(app, stream.next()).expect("end").is_none());
                        }
                        let notice = turn::TEST
                            .try_run(app, client.next())
                            .expect("suffix")
                            .map_err(Operation::from)
                            .expect("notice");
                        assert_eq!(notice.pid(), id);
                    }
                    let total = trace.finish();
                    assert_eq!(total.allocations, total.deallocations);
                    assert_eq!(total.allocated_bytes, total.deallocated_bytes);
                    assert_eq!(
                        try_drive(app, query())
                            .expect("reused")
                            .usage()
                            .bytes()
                            .get(),
                        bytes
                    );
                    Ok(())
                })
                .map_err(|cause| topology::describe("row pressure", cause))?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("pressure peer")
}
