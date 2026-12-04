use crate::common::postgres::startup;
use crate::common::postgres::{Frame, accept::Listener, read_empty, startup::Stream};
use cartel_pg::api::tx::Builder;
use cartel_pg::{api, api::tx::control::error::Kind, port};
use common::{port::*, topology};
use dope::core::platform::thread;
use dope::runtime::process;
use dope::{manifold::client::side, manifold::timing::Throughput, net::link::oneshot};
use dope_test::harness::peer;
use std::{net::SocketAddr, net::TcpListener, time::Duration};

pub mod common;

#[test]
fn rejects_second_key() {
    use cartel_pg::{Error::Protocol, protocol::Reason};

    for width in [7, 8] {
        peer::TcpScript::with(
            move |socket| {
                socket.prepare()?;
                startup::read(socket)?;
                socket.write_all(&Frame::new(b'R', &[0; 4]).encode())?;
                socket.write_all(&Frame::new(b'K', &[0; 8]).encode())?;
                socket.write_all(&Frame::new(b'K', &[0; 8][..width]).encode())?;
                socket.read_closed()
            },
            |server| {
                let error = Queries::startup(server.addr(), Queries::capacity(), |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                        .expect("PostgreSQL driver")
                })
                .expect("PostgreSQL topology");
                assert!(match error {
                    Some(Protocol(Reason::BackendKeyWidth { actual })) =>
                        width == 7 && actual.get() == 7,
                    Some(Protocol(Reason::DuplicateBackendKey)) => width == 8,
                    _ => false,
                });
                server.finish().expect("peer").expect("startup protocol");
            },
        )
        .expect("listener");
    }
}

#[test]
fn closes_before_send() {
    use cartel_pg::protocol::encode::Error::Capacity;

    let mut capacity = Queries::capacity();
    capacity.requests.frame_bytes = 1;
    peer::TcpScript::with(
        |socket| socket.read_closed(),
        |server| {
            let error = Queries::startup(server.addr(), capacity, |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
                    .expect("PostgreSQL driver")
            })
            .expect("PostgreSQL topology");
            assert!(
                matches!(error, Some(cartel_pg::Error::Request(Capacity { required, capacity: 1 }))
                if required.get() == 4)
            );
            server.finish().expect("peer").expect("empty connection");
        },
    )
    .expect("listener");
}

#[test]
fn cancel_errno() {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    thread::Join::scope(
        move || {
            let listener =
                peer::TcpAcceptor::try_adopt(listener.into()).expect("listener admission");
            let mut primary = Listener::accept_within(&listener, Duration::from_secs(1))
                .expect("peer connection");
            Stream::try_start(&mut primary, Some((0, 0))).expect("backend key handshake");
            read_empty(&primary, b'S').expect("BEGIN request");
            drop(listener);
            primary
                .write_all(&Frame::new(b'C', b"BEGIN\0").encode())
                .expect("BEGIN CommandComplete");
            primary
                .write_all(&Frame::new(b'Z', b"T").encode())
                .expect("tx ReadyForQuery");
            read_empty(&primary, b'S').expect("ROLLBACK request");
            primary
                .write_all(&Frame::new(b'C', b"ROLLBACK\0").encode())
                .expect("ROLLBACK CommandComplete");
            primary
                .write_all(&Frame::new(b'Z', b"I").encode())
                .expect("idle ReadyForQuery");
            primary
                .read_closed()
                .expect("rollback and native shutdown observed");
        },
        process::STACK,
        |join| {
            let result = (|| {
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    Queries::try_cancel().expect("cancel config"),
                );
                topology::try_run(
                    plan,
                    addr,
                    (1, 1_024),
                    Throughput,
                    |mut runtime| {
                        let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                        assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
                        let tx = runtime
                            .drive(Builder::new(client).begin())
                            .expect("runtime")
                            .ok()
                            .expect("tx");
                        let token = tx.cancel_token().expect("backend key data");
                        assert_eq!(token.pid(), 0);
                        let failure = runtime.drive(token.cancel()).expect("cancellation runtime");
                        assert!(
                            failure.as_ref().is_err_and(
                                |error| matches!(error.kind(), Kind::Delivery { target, cause }
                if target == token.target()
                && matches!(cause, side::Error::Delivery(oneshot::Error::Connect(errno))
                if errno.is_refused()))
                            ),
                            "exact cancellation target and native refusal"
                        );
                        assert!(matches!(runtime.drive(tx.rollback()), Ok(Ok(()))));
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("PostgreSQL installation")
                            .expect("PostgreSQL session")
                    },
                )
                .expect("PostgreSQL topology");
            })();
            (result, join.finish())
        },
    )
    .expect("server start and join");
}
