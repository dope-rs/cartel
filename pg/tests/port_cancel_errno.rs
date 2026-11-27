use crate::common::postgres::{Frame, accept::Listener, read_empty, startup::Stream};
use cartel_pg::{api, api::tx::control::error::Kind, port};
use common::{port::*, topology};
use dope::{manifold::client::side, manifold::timing::Throughput, net::link::oneshot};
use dope_fiber::BlockOn as _;
use dope_test::harness::peer;
use std::{net::SocketAddr, net::TcpListener, time::Duration};

pub mod common;

#[test]
fn rejects_second_backend_key() {
    use cartel_pg::{Error::Protocol, protocol::Reason};

    for width in [7, 8] {
        peer::TcpScript::with(
            move |socket| {
                socket.prepare()?;
                common::postgres::startup::read(socket)?;
                socket.write_all(&Frame::new(b'R', &[0; 4]).encode())?;
                socket.write_all(&Frame::new(b'K', &[0; 8]).encode())?;
                socket.write_all(&Frame::new(b'K', &[0; 8][..width]).encode())?;
                socket.read_closed()
            },
            |server| {
                let error =
                    topology::startup_driver_error(server.addr(), Queries::cancel_capacity());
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
fn startup_encoding_failure_closes_before_send() {
    use cartel_pg::protocol::encode::Error::Capacity;

    let mut capacity = Queries::cancel_capacity();
    capacity.requests.frame_bytes = 1;
    peer::TcpScript::with(
        |socket| socket.read_closed(),
        |server| {
            let error = topology::startup_driver_error(server.addr(), capacity);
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
    dope::core::platform::thread::raw::scope(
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
        dope::runtime::process::STACK,
        |join| {
            let result = (|| {
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    Queries::try_cancel().expect("cancel config"),
                );
                topology::run(plan, addr, (1, 1_024), Throughput, |mut runtime| {
                    let client: api::Client<api::Context<'_, '_, '_, _, _>> = runtime.root_client();

                    assert!(matches!(
                        runtime.block_on(client.status().wait_ready()),
                        Ok(Ok(()))
                    ));
                    let tx = runtime
                        .block_on(client.transaction().begin())
                        .expect("runtime")
                        .ok()
                        .expect("tx");
                    let token = tx.cancel_token().expect("backend key data");
                    assert_eq!(token.pid(), 0);
                    let failure = runtime
                        .block_on(token.cancel())
                        .expect("cancellation runtime");
                    assert!(
                        failure.as_ref().is_err_and(
                            |error| matches!(error.kind(), Kind::Delivery { target, cause }
                if target == token.target()
                && matches!(cause, side::Error::Delivery(oneshot::Error::Connect(errno))
                if errno.is_refused()))
                        ),
                        "exact cancellation target and native refusal"
                    );
                    assert!(matches!(runtime.block_on(tx.rollback()), Ok(Ok(()))));
                });
            })();
            (result, join.finish())
        },
    )
    .expect("server start and join");
}
