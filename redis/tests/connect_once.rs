use crate::common::connect::{App, Peer, Request};
use crate::common::session;
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    Bytes, Value,
    client::{connect, settings},
    protocol::parser::storage::Storage,
    value::{Event, reply},
};
use dope::core::executor::task::Join;
use dope::{
    core::{
        client::Pair,
        driver::{route::Id, settings::claim},
        executor::session::PROPAGATE,
        io::socket,
    },
    manifold::{
        client::{
            attempt::{ConnectFault, StreamTarget},
            close,
            conn::open::Exhaustion,
        },
        network::{conn::event::ConnectError, listener},
        timing::Balanced,
    },
    net::{tcp::Tcp, unix::Unix},
};
use dope_test::harness::support::file::Directory;
use std::path::Path;
use dope_test::{alloc::Tracker, fibers, harness::{Executor, GUARD}, reclaim::Reports};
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
    Executor((), layout)
        .try_run(&mut reports, |core, (a, b): &mut (_, _), seed| {
            let (routes, left) = seed.split().1.split();
            let right = routes.split().1.rank::<1>();
            let mut parser = Storage::default();
            let first =
                <connect::Endpoint<'_, '_, _>>::try_new(&plan.config, &mut parser, core.driver())
                    .expect("first endpoint");
            let first = first
                .try_bind(&plan.config, plan.init, plan.layout, core.driver(), left.rank::<0>(), a)
                .expect("first connector");
            let mut parser = Storage::default();
            let other =
                <connect::Endpoint<'_, '_, _>>::try_new(&second.config, &mut parser, core.driver())
                    .expect("second endpoint");
            let second = other
                .try_bind(&second.config, second.init, second.layout, core.driver(), right, b)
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
        })
        .expect("executor completion");
    reports.assert_empty();
}

#[test]
fn unix_missing_path() {
    let root = Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), "redis", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let addr = socket::Unix::from_path(&root.path().join("absent")).expect("Unix address");
    let config = session::BASE.build().expect("Redis config");
    let plan = connect::Plan::<0>::new(config, frame::Plan::new()).expect("one connection");
    let second = connect::Plan::<1>::new(config, frame::Plan::new()).expect("second source");
    let layout = claim::Needs::from_tree(&(&plan, &second))
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("connector layout");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    Executor((), layout)
        .try_run(&mut reports, |core, (a, b): &mut (_, _), seed| {
            let (routes, left) = seed.split().1.split();
            let right = routes.split().1.rank::<1>();
            let mut parser = Storage::default();
            let first =
                connect::Endpoint::<0, Unix>::try_new(&plan.config, &mut parser, core.driver())
                    .expect("first endpoint");
            let first = first
                .try_bind(&plan.config, plan.init, plan.layout, core.driver(), left.rank::<0>(), a)
                .expect("first connector");
            let mut parser = Storage::default();
            let other =
                connect::Endpoint::<1, Unix>::try_new(&second.config, &mut parser, core.driver())
                    .expect("second endpoint");
            let second = other
                .try_bind(&second.config, second.init, second.layout, core.driver(), right, b)
                .expect("second connector");
            assert!(
                PROPAGATE
                    .run(core, Pair::new(first, second), GUARD, |runtime| {
                        let target = StreamTarget::new(&addr, socket::option::Set::EMPTY);
                        let (contact, _) = runtime.root_client();
                        let result = fibers::TEST
                            .try_run(runtime, contact.connect(target))
                            .expect("attempt must settle");
                        assert!(matches!(
                            result,
                            Err(connect::Error::Attempt {
                                cause: ConnectFault::Transport(ConnectError::Connect(cause)),
                                ..
                            }) if cause == dope::core::Errno::NOT_FOUND
                        ));
                    })
                    .is_ok()
            );
        })
        .expect("executor completion");
    reports.assert_empty();
}

#[test]
fn unix_peer_connects() {
    let root = Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), "redis", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let path = root.path().join("redis");
    let addr = socket::Unix::from_path(&path).expect("Unix address");
    let bound = addr.listen().expect("peer listener");
    let config = session::BASE.build().expect("Redis config");
    let init = frame::Plan::new()
        .user(b"user", b"secret")
        .expect("ACL auth")
        .select(3);
    let plan = connect::Plan::<0>::new(config, init).expect("one connection");
    let Peer(layout, peer, mut reports) = Peer::try_new::<Balanced, 1>(&plan).expect("topology");
    Executor((), layout)
        .try_run(&mut reports, |core, (db, net): &mut (_, ()), seed| {
            let (routes, route) = seed.split().1.split();
            let grant = (routes.split().1.rank::<1>(), net);
            let mut parser = Storage::default();
            let endpoint =
                connect::Endpoint::<0, Unix>::try_new(&plan.config, &mut parser, core.driver())
                    .expect("endpoint");
            let host = endpoint
                .try_bind(
                    &plan.config,
                    plan.init,
                    plan.layout,
                    core.driver(),
                    route.rank::<0>(),
                    db,
                )
                .expect("connector");
            let port = peer
                .try_build(core.driver().storage())
                .expect("peer storage");
            let watch = listener::Watch::new();
            let app =
                App::try_listen::<Unix, _, 1>(host, &port, bound, &watch, core.driver(), grant)
                    .expect("install peer");
            let peer = app.listener.handle();
            assert!(
                PROPAGATE
                    .run(core, app, GUARD, |runtime| {
                        let contact = runtime.client(App::connector);
                        let client = dope_fiber::fiber!('_ => async move {
                            let target = StreamTarget::new(&addr, socket::option::Set::EMPTY);
                            let connected = contact.connect(target).await.expect("AUTH and SELECT ready");
                            drop(connected);
                        });
                        let server = dope_fiber::fiber!('_ => async move {
                            let mut io = peer.accept().await.ok().expect("accept first connection");
                            let login = b"*3\r\n$4\r\nAUTH\r\n$4\r\nuser\r\n$6\r\nsecret\r\n";
                            assert!(Request(login).try_read(&mut io).await.is_ok(), "peer read");
                            assert!(io.write_all(b"+OK\r\n").await.is_ok());
                            let select = b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n";
                            assert!(Request(select).try_read(&mut io).await.is_ok(), "peer read");
                            assert!(io.write_all(b"+OK\r\n").await.is_ok());
                            assert!(matches!(io.read().await, Ok(None)), "client must close owned attempt");
                        });
                        fibers::TEST
                            .try_run(runtime, Join::new(client, server))
                            .expect("one-shot exchange");
                    })
                    .is_ok()
            );
        })
        .expect("executor completion");
    reports.assert_empty();
    assert!(path.exists());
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
        let Peer(layout, peer, mut reports) =
            Peer::try_new::<Balanced, 1>(&plan).expect("topology");
        Executor((), layout)
            .try_run(&mut reports, |core, (db, net): &mut (_, ()), seed| {
                let (routes, route) = seed.split().1.split();
                let grant = (routes.split().1.rank::<1>(), net);
                let mut parser = Storage::default();
                let endpoint =
                    connect::Endpoint::<0>::try_new(&plan.config, &mut parser, core.driver())
                        .expect("endpoint");
                let host = endpoint
                    .try_bind(
                        &plan.config,
                        plan.init,
                        plan.layout,
                        core.driver(),
                        route.rank::<0>(),
                        db,
                    )
                    .expect("connector");
                let addr = bound.local_addr();
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let app =
                    App::try_listen::<Tcp, _, 1>(host, &port, bound, &watch, core.driver(), grant)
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
            })
            .expect("executor completion");
        reports.assert_empty();
    }
}
