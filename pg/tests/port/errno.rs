use crate::common::postgres::startup;
use crate::common::postgres::{Frame, accept::Listener as _, read_empty, retire, startup::Stream};
use crate::common::{external::runtime::Operation::Driver, port::*, topology};
use cartel_pg::api::tx::control::error::Kind;
use dope::core::dope_sys::thread;
use dope::manifold::{client::side, network::conn::oneshot, timing::Throughput};
use dope::runtime::process;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer;
use std::{net::SocketAddr, net::TcpListener, time::Duration};

#[test]
fn rejects_startup() {
    use cartel_pg::{
        Error,
        protocol::{Reason, encode::Error::Capacity},
    };

    for width in [Some(7), Some(8), None] {
        peer::TcpScript::with(
            move |socket| {
                if let Some(width) = width {
                    socket.prepare()?;
                    startup::read(socket)?;
                    socket.write_all(startup::AUTH_OK)?;
                    for length in [8, width] {
                        socket.write_all(&Frame::new(b'K', &[0; 8][..length]).encode())?;
                    }
                }
                socket.read_closed()
            },
            |server| {
                let mut capacity = Queries::CAPACITY;
                if width.is_none() {
                    capacity.requests.frame_bytes = 1;
                }
                let plan = try_plan::<Empty>(capacity).expect("startup plan");
                let error = Queries::startup(server, plan)
                    .expect("PostgreSQL startup")
                    .err()
                    .expect("startup rejected");
                assert!(match (width, error) {
                    (Some(7), Driver(Error::Protocol(Reason::BackendKeyWidth { actual }))) =>
                        actual.get() == 7,
                    (Some(8), Driver(Error::Protocol(Reason::DuplicateBackendKey))) => true,
                    (
                        None,
                        Driver(Error::Request(Capacity {
                            required,
                            capacity: 1,
                        })),
                    ) => required.get() == 4,
                    _ => false,
                });
            },
        )
        .expect("listener");
    }
}

#[test]
fn cancel_errno() -> Result<(), topology::Failure> {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let (result, ()) = thread::Join::scope(
        move || {
            let listener =
                peer::TcpAcceptor::try_adopt(listener.into()).expect("listener admission");
            let primary = listener
                .try_start(Some(Duration::from_secs(1)), Some((0, 0)))
                .expect("backend key handshake");
            read_empty(&primary, b'S').expect("BEGIN request");
            drop(listener);
            primary.write_all(retire::BEGUN).expect("transaction begun");
            primary.sync(retire::ROLLED_BACK).expect("rollback");
            primary
                .read_closed()
                .expect("rollback and native shutdown observed");
        },
        process::STACK,
        |join| {
            let result = {
                let plan = try_plan::<Empty>(Queries::CAPACITY).expect("cancel config");
                topology::try_run(plan, addr, (1, 1_024), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let tx = try_drive(runtime, client.begin()).expect("transaction");
                    let token = tx.cancel_token().expect("backend key data");
                    assert_eq!((tx.backend_pid(), token.pid()), (Some(0), 0));
                    let failure = runtime
                        .drive((), token.cancel())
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
                    assert!(matches!(runtime.drive((), tx.rollback()), Ok(Ok(()))));
                })
            };
            (result, join.finish())
        },
    )
    .expect("server start and join");
    result
}
