use crate::common::topology;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::reply::{self, owned};
use cartel_pg::schema::TypedQuery as _;
use common::port::{Empty, Queries, try_plan};
use common::postgres::{Error, Frame, SettleError, accept, read_empty, startup::Stream as _};
use common::wire::checked::Database;
use dope::core::executor::task::PollFn;
use dope::{
    core::{
        Backend, Errno,
        dope_sys::io::poll::{Entry, Poll as _},
    },
    manifold::timing::Throughput,
};
use dope_test::alloc::Tracker;
use dope_test::{
    fibers,
    harness::peer::{AcceptScript, TcpScript},
};
use std::time::Duration;
use std::{os::fd::AsFd as _, task::Poll};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn startup_closes_live() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| socket.reject(),
        |server| {
            let plan = try_plan::<Empty>(Queries::REPLY_CAPACITY).expect("port configuration");
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = runtime.root_client();
                let first = runtime
                    .drive((), client.wait_ready())
                    .expect("startup driver");
                let Err(first) = first else {
                    assert!(first.is_err(), "startup rejected");
                    return;
                };
                let fields = first.as_server().expect("startup server error").primary();
                assert_eq!(
                    (fields.code.as_str(), fields.message),
                    ("23505", "duplicate key")
                );
                let text = format!("{first:?}");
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
                    "startup must retain the server error: {next:?}"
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
                        let client = runtime.root_client();
                        assert!(
                            matches!(runtime.drive((), client.wait_ready()), Ok(Ok(()))),
                            "PostgreSQL connection ready for {expected:?}"
                        );
                        let rejected = runtime
                            .drive((), client.command("SELECT 1"))
                            .expect("runtime")
                            .err();
                        Tracker::count(|| {
                            rejected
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
fn reconnects_with_error() -> Result<(), topology::Failure> {
    pending_diagnostic(b"SFATAL\0VFATAL\0C57P01\0Mclosed\0\0", true, "FATAL", true)
}

#[test]
fn keeps_pending_errors() -> Result<(), topology::Failure> {
    for (detail, buffered, severity) in [
        (b"Mclosed\0C57P01\0SFATAL\0\0".as_slice(), false, "FATAL"),
        (
            b"Slocal\0Mclosed\0CXX000\0VPANIC\0Doptional\0\0".as_slice(),
            true,
            "PANIC",
        ),
    ] {
        pending_diagnostic(detail, buffered, severity, false)?;
    }
    Ok(())
}

fn pending_diagnostic(
    detail: &[u8],
    buffered: bool,
    severity: &str,
    detached: bool,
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
                .write_all(&Frame::new(b'E', detail).encode())
                .map_err(Error::Io)
                .map_err(SettleError::Command)?;
            socket.read_closed().map_err(SettleError::Close)?;
            drop(socket);
            if detached {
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
            let plan = try_plan::<Database>(caps).expect("one retained value");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut rows = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                if buffered {
                    let row = runtime
                        .drive((), rows.next())
                        .expect("row driver")
                        .ok()
                        .flatten()
                        .expect("retained row");
                    fibers::TEST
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
                    if detached {
                        drop(rows);
                        drop(row);
                        fibers::TEST
                            .try_run(runtime, client.wait_ready())
                            .expect("replacement driver")
                            .expect("replacement PostgreSQL");
                        let mut rows = TextQuery::cursor(client, ());
                        for expected in [(2, "replacement"), (3, "next")] {
                            let row = runtime
                                .drive((), rows.next())
                                .expect("row driver")
                                .expect("reused reply entry")
                                .expect("replacement row");
                            assert_eq!((row.lease, row.name), expected);
                        }
                        runtime
                            .drive((), rows.finish())
                            .expect("finish driver")
                            .expect("ready");
                        return;
                    }
                }
                let error = runtime
                    .drive((), rows.next())
                    .expect("failure driver")
                    .err()
                    .expect("fatal diagnostic");
                let kind = error.kind();
                assert!(
                    matches!(kind, reply::Kind::Server(fields)
                            if (fields.severity, fields.message) == (severity, "closed")
                                && matches!((fields.code.as_str(), fields.code.is_transient()),
                                    ("57P01", true) | ("XX000", false))),
                    "unexpected fatal diagnostic {kind:?}"
                );
                assert!(client.live_count() == 0);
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
