use crate::common::connect::{App, Request};
use crate::common::session;
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    Bytes, Value,
    client::{connect, settings},
    protocol::parser::storage::Storage,
    value::{Event, reply},
};
use dope::core::executor::task::Join;
use dope::manifold::network::listener::topology::Layout;
use dope::{
    core::{
        client::Pair,
        executor::{Build as _, session::PROPAGATE},
    },
    core::{
        driver::{
            route::{Id, KeyTag, table::conn::Capacity},
            settings::claim,
        },
        io::socket,
    },
    manifold::{
        app::receive,
        client::{
            attempt::{ConnectFault, StreamTarget},
            close,
            conn::open::Exhaustion,
        },
        network::{conn::event::ConnectError, listener, wire::Identity},
        timing::Balanced,
    },
};
use dope_fiber::net::server;
use dope_test::{alloc::Tracker, fibers, harness::GUARD, reclaim::Reports};
use o3::base::time::Positive;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_first_refusal() {
    let config = session::BASE.build().expect("Redis config");
    let plan = connect::Plan::<0>::new(config, frame::Plan::new()).expect("one connection");
    let second = connect::Plan::<1>::new(config, frame::Plan::new()).expect("second source");
    let layout = claim::Needs::from_tree(&(&plan, &second))
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    ().run(
        layout,
        (),
        (plan, second),
        &mut reports,
        |(plan, other), _, core| {
            let mut parser = Storage::default();
            let first = connect::Endpoint::try_new(&plan.config, &mut parser, core.driver())
                .expect("first endpoint");
            let first = first
                .try_bind(&plan.config, plan.init, plan.layout, core.driver())
                .expect("first connector");
            let mut parser = Storage::default();
            let second = connect::Endpoint::try_new(&other.config, &mut parser, core.driver())
                .expect("second endpoint");
            let second = second
                .try_bind(&other.config, other.init, other.layout, core.driver())
                .expect("second connector");
            assert!(
                PROPAGATE
                    .run(core, Pair::new(first, second), GUARD, |runtime| {
                        let target = StreamTarget::new(
                            &([127, 0, 0, 1], 0).into(),
                            socket::option::Set::EMPTY,
                        );
                        let (contact, _) = runtime.root_client();
                        let result = fibers::TEST
                            .try_run(runtime, contact.connect(target))
                            .expect("first attempt must settle");
                        let key = match result {
                            Err(connect::Error::Attempt {
                                key,
                                cause: ConnectFault::Transport(ConnectError::Connect(cause)),
                            }) if cause.is_refused() => key,
                            _ => panic!("native refusal must retain its attempt"),
                        };
                        let error: reply::Failure<_, Bytes<'_, '_>> = Tracker::no_alloc(|| {
                            cartel_redis::Error::ConnectionExhausted {
                                key,
                                cause: Exhaustion::Identity,
                            }
                            .into()
                        });
                        assert!(matches!(
                            error,
                            reply::Failure::Control(cartel_redis::Error::ConnectionExhausted {
                                key: actual, cause: Exhaustion::Identity,
                            }) if actual == key
                        ));
                        assert_eq!(format!("{error:?}"), format!("{:?}", error.diagnostic()));
                    },)
                    .is_ok()
            );
        },
        |entry| entry.expect("executor completion"),
    );
    reports.assert_empty();
}

#[test]
fn initialization_lifetime() {
    const BYTES: &[u8] = &[0xff; 12 * 1024];
    let wire = [b"$12288\r\n".as_slice(), BYTES, b"\r\n"].concat();
    let wire = wire.as_slice();
    let config = settings::Builder::new(settings::Capacities {
        response_frame_bytes: wire.len(),
        response_bytes: wire.len(),
        ..session::CAPACITIES
    })
    .window(Positive::from_secs::<1>())
    .build()
    .expect("Redis config");
    for auth in [
        Some(b"+OK\r\n+OK\r\n".as_slice()),
        Some(b"+OK\r\n+OK".as_slice()),
        None,
        Some(b"-WRONGPASS invalid user\r\n".as_slice()),
        Some(b"+OK\r\n".as_slice()),
    ] {
        let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let init = frame::Plan::new()
            .user(b"user", b"secret")
            .expect("ACL auth")
            .select(3);
        let plan = connect::Plan::<0>::new(config, init).expect("one connection");
        let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<1>(), Identity);
        let listen = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<1>());
        let layout = claim::Needs::from_tree(&(&plan, &listen))
            .and_then(|needs| needs.resolve::<Balanced>())
            .expect("topology");
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        ().run(
            layout,
            (),
            (plan, peer, bound, auth),
            &mut reports,
            |(plan, peer, bound, auth), _, core| {
                let mut parser = Storage::default();
                let endpoint = connect::Endpoint::try_new(&plan.config, &mut parser, core.driver())
                    .expect("endpoint");
                let host = endpoint
                    .try_bind(&plan.config, plan.init, plan.layout, core.driver())
                    .expect("connector");
                let addr = bound.local_addr();
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let app = App::try_listen::<1>(host, &port, bound, &watch, core.driver())
                    .expect("install peer");
                let peer = app.listener.handle();
                assert!(PROPAGATE.run(
                    core, app, GUARD, |runtime| {
                        let contact = runtime.client(App::connector);
                let client = dope_fiber::fiber!('_ => async move {
                    let target = StreamTarget::new(&addr, socket::option::Set::EMPTY);
                    let result = contact.connect(target).await;
                    match auth {
                        None => assert!(matches!(result, Err(connect::Error::Ready(cartel_redis::Error::Closed(close::Reason::Remote))))),
                        Some(reply) if reply[0] == b'-' => assert!(matches!(result,
                            Err(connect::Error::Ready(cartel_redis::Error::Handshake(error)))
                            if error.step == frame::Step::Authenticate && error.kind == cartel_redis::init::Kind::Rejected
                                && matches!(&error.frame, Ok(frame) if frame.as_ref() == b"-WRONGPASS invalid user\r\n")
                        )),
                        Some(reply) if reply != b"+OK\r\n" => assert!(matches!(result,
                            Err(connect::Error::Ready(cartel_redis::Error::UnexpectedResponse))
                        ), "buffered startup ACK must not authorize SELECT"),
                        Some(_) => {
                            let connected = result.expect("AUTH and SELECT ready");
                            let redis = connected.redis();
                            let raw = redis.cmd::<frame::Reply>(&[b"GET", b"key"]).await.expect("retained GET");
                            let Event::Bulk(bytes) = raw.value() else { panic!("bulk") };
                            let pointer = bytes.as_ref().as_ptr();
                            let Err(reply::Failure::Decode(reply::Decode::Ownership { value, cause })) =
                                Tracker::fail_after(0, || raw.decode::<Value>()) else { panic!("ownership") };
                            assert!(matches!(cause, o3::buffer::storage::AllocError::Exhausted(_)));
                            assert_eq!((value.as_ptr(), value.as_ref()), (pointer, BYTES));
                            let Err((value, _)) = Tracker::fail_after(0, || value.try_own()) else {
                                panic!("retained source");
                            };
                            assert_ne!(value.try_own().expect("independent bulk").as_ref().as_ptr(), pointer);
                        }
                    }
                });
                let server = dope_fiber::fiber!('_ => async move {
                    let mut io = peer.accept().await.ok().expect("accept first connection");
                    let login = b"*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$6\r\nsecret\r\n";
                    assert!(Request(login).try_read(&mut io).await.is_ok(), "peer read");
                    let Some(reply) = auth else { return; };
                    assert!(io.write_all(reply).await.is_ok());
                    if reply == b"+OK\r\n" {
                        for (request, response) in [
                            (b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n".as_slice(), b"+OK\r\n".as_slice()),
                            (b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", wire),
                        ] {
                            assert!(Request(request).try_read(&mut io).await.is_ok(), "peer read");
                            assert!(io.write_all(response).await.is_ok());
                        }
                    }
                    assert!(matches!(io.read().await, Ok(None)), "client must close owned attempt");
                });
                fibers::TEST.try_run(runtime, Join::new(client, server)).expect("one-shot exchange");

                    },
                ).is_ok());
            },
            |entry| entry.expect("executor completion"),
        );
        reports.assert_empty();
    }
}
