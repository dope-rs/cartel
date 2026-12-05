use crate::common::topology;
use cartel_pg::api::results::Row;
use cartel_pg::api::traits::Stream as _;
use cartel_pg::port::config;
use cartel_pg::{port, reply::owned};
use cartel_pg::{reply, reply::server::Fields};
use common::port::Queries;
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
fn startup_closes_live() {
    TcpScript::with(
        |socket| socket.reject(),
        |server| {
            let plan = port::Port::<Queries>::plan(
                cartel_pg::Config::new("user".into(), "password".into(), "database".into())
                    .expect("database configuration"),
                Queries::try_reply().expect("port configuration"),
            );
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = runtime.root_client();
                let first = runtime
                    .drive(client.wait_ready())
                    .expect("startup driver")
                    .err()
                    .expect("startup rejection");
                assert!(matches!(
                    &first,
                    reply::Error::Server(error)
                        if error.fields().code().as_str() == "23505"
                            && error.fields().message() == "duplicate key"
                ));

                runtime
                    .drive(PollFn::new(|context| {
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

                assert!(matches!(
                    runtime.drive(client.wait_ready()),
                    Ok(Err(reply::Error::Server(error)))
                        if error.fields().code().as_str() == "23505"
                            && error.fields().message() == "duplicate key"
                ));
            })
            .map_err(topology::diagnostic)
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("startup peer execution")
                .expect("startup peer protocol");
        },
    )
    .expect("startup peer");
}

#[test]
fn request_errors() {
    for (frame, expected) in accept::REPLIES {
        let (reply, alloc) = TcpScript::with(
            move |socket| {
                socket.prepare()?;
                Database::begin(socket)?;
                socket.write_all(&Frame::batch([frame, Frame::new(b'Z', b"I")]))?;
                socket.read_closed()
            },
            |server| {
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database configuration"),
                    Queries::try_reply().expect("test configuration"),
                );
                let result =
                    topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                        let client = runtime.root_client();
                        assert!(
                            matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))),
                            "PostgreSQL connection ready for {expected:?}"
                        );
                        let error = runtime
                            .drive(client.command("SELECT 1"))
                            .expect("runtime")
                            .err()
                            .expect("query must be rejected");
                        Tracker::count(|| error.try_own().ok().expect("escape server reply"))
                    })
                    .map_err(topology::diagnostic)
                    .expect("PostgreSQL topology");
                server
                    .finish()
                    .expect("reply server")
                    .expect("reply protocol");
                result
            },
        )
        .expect("reply peer");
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
                let fields = Fields::from_owned(reply.as_server().expect("server ErrorResponse"));
                assert_eq!(fields.severity(), "ERROR");
                assert_eq!(fields.code().as_str(), "23505");
                assert_eq!(fields.message(), "duplicate key");
                let ctx = fields.context();
                assert_eq!(ctx.detail(), Some("row already exists"));
                assert_eq!(ctx.hint(), Some("use another key"));
                assert_eq!(ctx.position().map(|value| value.get()), Some(42));
                assert_eq!(ctx.inner_pos().map(|value| value.get()), Some(7));
                assert_eq!(ctx.inner_query(), Some("SELECT 1"));
                assert_eq!(ctx.location(), Some("constraint check"));
                assert_eq!(ctx.schema(), Some("public"));
                assert_eq!(ctx.table(), Some("users"));
                assert_eq!(ctx.column(), Some("id"));
                assert_eq!(ctx.data_type(), Some("int8"));
                assert_eq!(ctx.constraint(), Some("users_pkey"));
                assert_eq!(ctx.file(), Some("nbtinsert.c"));
                assert_eq!(ctx.line().map(|value| value.get()), Some(u32::MAX));
                assert_eq!(ctx.routine(), Some("_bt_check_unique"));
            }
        }
    }
}

#[test]
fn reconnects_with_error() {
    pending_diagnostic(b"SFATAL\0VFATAL\0C57P01\0Mclosed\0\0", true, "FATAL", true);
}

#[test]
fn keeps_pending_errors() {
    for (detail, buffered, severity) in [
        (
            b"SFATAL\0VFATAL\0C57P01\0Mclosed\0\0".as_slice(),
            false,
            "FATAL",
        ),
        (
            b"SPANIC\0VPANIC\0CXX000\0Mclosed\0\0".as_slice(),
            true,
            "PANIC",
        ),
    ] {
        pending_diagnostic(detail, buffered, severity, false);
    }
}

fn pending_diagnostic(detail: &[u8], buffered: bool, severity: &str, detached: bool) {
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
                Database::serve(&next, [[Database::text(2, b"replacement").as_slice()]])
                    .map_err(SettleError::Command)?;
                next.read_closed().map_err(SettleError::Stop)?;
            }
            Ok::<_, SettleError>(())
        },
        |server| {
            let mut caps = Queries::try_reply().expect("reply capacity").capacities();
            caps.inflight = 1;
            caps.responses.items = 1;
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("database configuration"),
                <config::Config>::new(caps).expect("one retained value"),
            );
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = runtime.root_client();
                runtime
                    .drive(client.wait_ready())
                    .expect("ready driver")
                    .ok()
                    .expect("ready PostgreSQL");
                let mut rows = client.run_stream::<TextQuery, _, _>(());
                if buffered {
                    let row = runtime
                        .drive(rows.next())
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
                            .ok()
                            .expect("replacement PostgreSQL");
                        let row = fibers::TEST
                            .try_run(
                                runtime,
                                client.run_first::<TextQuery, _, _, Row<'_, '_, _>>(()),
                            )
                            .expect("replacement query driver")
                            .ok()
                            .expect("reused reply entry");
                        let row = row.decode().expect("replacement row");
                        assert_eq!((row.lease, row.name), (2, "replacement"));
                        return;
                    }
                }
                let error = runtime
                    .drive(rows.next())
                    .expect("failure driver")
                    .err()
                    .expect("fatal diagnostic");
                let kind = error.kind();
                assert!(
                    matches!(kind, reply::Kind::Server(fields)
                            if (fields.severity(), fields.message()) == (severity, "closed")),
                    "unexpected fatal diagnostic {kind:?}"
                );
                assert!(client.live_count() == 0);
            })
            .map_err(topology::diagnostic)
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("fatal peer")
                .expect("fatal protocol");
        },
    )
    .expect("fatal peer startup");
}
