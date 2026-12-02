use cartel_redis::{
    client::settings::{
        self, Builder,
        init::{Plan, Step},
    },
    init, value,
};
use common::{
    session::{config, hello::*},
    topology,
};
use dope::core::executor::task::Join;
use dope::{
    core::driver::route::Id, manifold::app::env::Bundle, manifold::client::close,
    manifold::network::wire::Identity, manifold::timing::Throughput, net::tcp::Tcp,
};
use dope_test::harness::peer;
use dope_test::{
    fibers::{self, TEST},
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;

type Env = Bundle<Tcp, Identity, Throughput>;

pub mod common;

#[test]
fn reconnect_replays_init() {
    AcceptScript::with(
        move |peer| {
            {
                let socket = peer.accept()?;
                assert_eq!(socket.read(&mut [0])?, 0, "AUTH needs a free request frame");
            }
            for epoch in 0..2 {
                let socket = peer.accept()?;
                for (request, step) in REQUESTS {
                    assert_eq!(read_request(&socket, request.len())?, request, "{step:?}");
                    socket.write_all(if step == Step::Eval {
                        b":0\r\n"
                    } else {
                        b"+OK\r\n"
                    })?;
                }
                assert_eq!(read_request(&socket, PING.len())?, PING);
                socket.write_all(b"+PONG\r\n")?;
                if epoch == 1 {
                    socket.read_wait(Some(GUARD))?;
                    assert_eq!(socket.read(&mut [0])?, 0, "replacement connection EOF");
                }
            }
            Ok::<_, peer::Error>(())
        },
        |server| {
            let init = Plan::new()
                .user("alice", "swordfish")
                .expect("authentication storage must allocate");
            let init = init
                .select(3)
                .name("worker")
                .expect("client name storage must allocate");
            let scope = *b"scope";
            let init = init.eval::<0, _>(Verify([&scope]));
            let prepared = topology::try_new::<Env, _, _, _>(
                config(Positive::from_millis::<25>()).expect("valid redis configuration"),
                server.addr(),
                init,
            )
            .expect("topology fixture completed");
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            dope_test::run_with(
                prepared.0,
                (),
                prepared.1,
                &mut reports,
                |node, _, core| {
                    let cartel_redis::client::Node {
                        config,
                        set,
                        plan,
                        init,
                    } = node;
                    let mut parser = cartel_redis::protocol::parser::storage::Storage::default();
                    let root =
                        cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                            .map_err(dope::manifold::BuildError::Factory)?;
                    let root = std::pin::pin!(root);
                    let root = root.as_ref().get_ref();
                    let host = root
                        .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                        .map_err(dope::manifold::BuildError::Create)?;
                    Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
                        core.with_quiesce(host, GUARD, |runtime| {
                            let redis = runtime.root_client();

                            let held = Join::new(
                                redis.command::<(), _>(&[b"PING"]),
                                redis.command::<(), _>(&[b"PING"]),
                            );
                            assert!(matches!(
                                TEST.try_run(runtime, redis.wait_active()),
                                Ok(Err(cartel_redis::Error::Request(
                                    cartel_redis::request::Error::Entries { .. }
                                )))
                            ));
                            let (left, right) = TEST
                                .try_run(runtime, held)
                                .expect("release waiting command frames");
                            for result in [left, right] {
                                assert!(matches!(
                                    result,
                                    Err(value::reply::Failure::Control(
                                        cartel_redis::Error::Request(
                                            cartel_redis::request::Error::Entries { .. }
                                        )
                                    ))
                                ));
                            }
                            TEST.try_run(
                                runtime,
                                dope_fiber::fiber!('_ => async move {
                                    loop {
                                        match redis.wait_active().await {
                                            Ok(()) => break,
                                            Err(cartel_redis::Error::Request(
                                                cartel_redis::request::Error::Entries { .. }
                                            )) => fibers::Yield::new().await,
                                            Err(error) => panic!(
                                                "unexpected init failure: {:?}",
                                                std::mem::discriminant(&error)
                                            ),
                                        }
                                    }
                                }),
                            )
                            .expect("request capacity recovery must reconnect");
                            assert!(matches!(
                                runtime.drive(redis.command::<(), _>(&[b"PING"])),
                                Ok(Ok(_))
                            ));
                            assert!(
                                matches!(
                                    runtime.drive(redis.command::<(), _>(&[b"PING"])),
                                    Ok(Err(_))
                                ),
                                "closed connection must be observed before replacement"
                            );
                            assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(_))));
                            assert!(matches!(
                                runtime.drive(redis.command::<(), _>(&[b"PING"])),
                                Ok(Ok(_))
                            ));
                        })
                    })
                },
            )
            .expect("Redis build")
            .expect("Redis session");
            reports.events().expect("valid reclaim observations");
            server
                .finish()
                .expect("finish Redis peer")
                .expect("Redis peer I/O");
        },
    )
    .expect("spawn Redis peer");
}

#[test]
fn rejection_stops_init() {
    for (expected, response, kind) in [
        (Step::Authenticate, REJECTED, Some(init::Kind::Rejected)),
        (Step::Select, REJECTED, Some(init::Kind::Rejected)),
        (Step::SetClientName, REJECTED, Some(init::Kind::Rejected)),
        (Step::Select, b":00017\r\n", Some(init::Kind::Unexpected)),
        (Step::Eval, REJECTED, Some(init::Kind::Rejected)),
        (Step::Eval, b"+OK\r\n", Some(init::Kind::Unexpected)),
        (Step::Eval, b":8\r\n", None),
    ] {
        AcceptScript::with(
            move |peer| {
                let socket = peer.accept()?;
                for (request, step) in REQUESTS {
                    assert_eq!(
                        read_request(&socket, request.len())?,
                        request,
                        "{step:?}"
                    );
                    if step == expected {
                        socket.write_all(response)?;
                        socket.read_wait(Some(GUARD))?;
                        assert_eq!(
                            socket.read(&mut [0])?,
                            0,
                            "a command followed rejected {expected:?}"
                        );
                        return Ok::<_, peer::Error>(Some(step));
                    }
                    socket.write_all(b"+OK\r\n")?;
                }
                Ok(None)
            },
            |server| {
                let init = Plan::new()
                    .user("alice", "swordfish")
                    .expect("authentication storage must allocate");
                let init = init
                    .select(3)
                    .name("worker")
                    .expect("client name storage must allocate");
                let scope = *b"scope";
                let init = init.eval::<0, _>(Verify([&scope]));
                let config = Builder::new(settings::Capacities {
                    inflight: 3,
                    response_values: 3,
                    ..common::session::CAPACITIES
                })
                .window(Positive::from_secs::<5>())
                .build()
                .expect("queued command and initialization frames");
                let prepared = topology::try_new::<Env, _, _, _>(
                    config,
                    server.addr(),
                    init,
                )
                .expect("topology fixture completed");
                let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
                dope_test::run_with(
                    prepared.0,
                    (),
                    (prepared.1, expected, response, kind),
                    &mut reports,
                    |(node, expected, response, kind), _, core| {
                        {
                            let cartel_redis::client::Node { config, set, plan, init } = node;
                            let mut parser = cartel_redis::protocol::parser::storage::Storage::default();
                            let root = cartel_redis::Port::<0>::try_new(&config, &mut parser, &mut core.driver())
                                .map_err(dope::manifold::BuildError::Factory)?;
                            let root = std::pin::pin!(root);
                            let root = root.as_ref().get_ref();
                            let host = root
                                .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                                .map_err(dope::manifold::BuildError::Create)?;
                            Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
                                core.with_quiesce(host, GUARD, |runtime| {
                                    let redis = runtime.root_client();
                                    let first = match runtime.drive(redis.command::<(), _>(&[b"PING"]))
                                        .expect("drive queued command before initialization")
                                    {
                                        Err(value::reply::Failure::Control(error)) => error,
                                        _ => panic!("initialization must reject queued command"),
                                    };
                                    runtime.drive(dope_fiber::fiber!('_ => async move {
                                        fibers::Yield::new().await;
                                        fibers::Yield::new().await;
                                    })).expect("yield rejected connection");
                                    let second = runtime.drive(redis.wait_active())
                                        .expect("drive repeated failure")
                                        .expect_err("rejection must persist");
                                    for error in [&first, &second] {
                                        match (kind, error) {
                                            (Some(kind), cartel_redis::Error::Handshake(error)) => assert!(
                                                error.step == expected && error.kind == kind
                                                    && matches!(&error.frame, Ok(frame) if frame.as_ref() == response),
                                                "repeated initialization failure: {error:?}; frame: {:?}",
                                                error.frame.as_ref().map(|frame| frame.as_ref())
                                            ),
                                            (None, cartel_redis::Error::InitReply(error)) => {
                                                assert_eq!(*error, init::Mismatch { expected: 0, actual: 8 });
                                            }
                                            _ => panic!("unexpected initialization failure: {:?}", std::mem::discriminant(error)),
                                        }
                                    }
                                })
                            })
                        }
                    },
                )
                .expect("Redis build")
                .expect("Redis session");
                reports.events().expect("valid reclaim observations");
                let rejected = server
                    .finish()
                    .expect("finish rejection peer")
                    .expect("rejection peer I/O")
                    .expect("rejected stage was not reached");
                assert_eq!(rejected, expected);
            },
        )
        .expect("spawn Redis rejection peer");
    }
}

#[test]
fn lane_failure_survives() {
    use dope::core::driver::settings::claim;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener, service},
    };
    use dope_fiber::net::server;

    for invalid in [false, true] {
        let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let addr = bound.local_addr();
        let config = Builder::new(settings::Capacities {
            connections: 2,
            admission_waiters: 2,
            inflight: 2,
            request_frame_bytes: 128,
            response_bytes: 256,
            response_values: 4,
            response_frame_bytes: 128,
            response_frame_values: 2,
        })
        .window(Positive::from_millis::<25>())
        .build()
        .expect("valid redis configuration");
        let init = (Plan::new().password("secret")).expect("authentication storage must allocate");
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(addr, addr),
        );
        let node = cartel_redis::client::plan::Plan::<0>::new(config)
            .assemble::<Env, _, _, _>(
                snapshot,
                settings::DEFAULT_BACKOFF,
                settings::DEFAULT_BACKOFF_MAXIMUM,
                init,
            )
            .expect("Redis plan");
        let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<2>(), Identity);
        let layout =
            listener::topology::Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<2>());
        let layout = claim::Needs::from_tree(&(&node, &layout))
            .and_then(|needs| needs.resolve::<Throughput>())
            .expect("topology");
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        dope_test::run_with(
            layout,
            (),
            (node, peer, bound, addr, invalid),
            &mut reports,
            |(node, peer, bound, addr, invalid), _, core| {
                let cartel_redis::client::Node {
                    config,
                    set,
                    plan,
                    init,
                } = node;
                let mut parser = cartel_redis::protocol::parser::storage::Storage::default();
                let root = cartel_redis::Port::try_new(&config, &mut parser, &mut core.driver())
                    .expect("Redis port");
                let root = std::pin::pin!(root);
                let root = root.as_ref().get_ref();
                let host = root
                    .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                    .expect("Redis connector");
                let hash = dope::runtime::random::HashState::new(
                    &mut core.driver(),
                    listener::Domain::DEFAULT,
                );
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let listener = server::Listener::<KeyTag<1>, Tcp, Identity, _>::adopt(
                    &port,
                    server::Config {
                        direct_flights: 0.into(),
                        bind: addr,
                        backlog: socket::Backlog::fixed::<2>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    &mut core.driver(),
                )
                .expect("install peer");
                let peer = listener.handle();
                core.with_quiesce(
                    common::connect::App::new(host, listener),
                    GUARD,
                    |rt| {
                        let redis = rt.client(common::connect::App::connector);
                        let mut bad = TEST
                            .try_run(rt, peer.accept())
                            .expect("bad lane accept driver")
                            .ok()
                            .expect("bad lane connection");
                        let mut good = TEST
                            .try_run(rt, peer.accept())
                            .expect("healthy lane accept driver")
                            .ok()
                            .expect("healthy lane connection");
                        TEST.try_run(
                            rt,
                            common::connect::expect(
                                &mut bad,
                                b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n",
                            ),
                        )
                        .expect("bad lane AUTH request");
                        TEST.try_run(
                            rt,
                            common::connect::expect(
                                &mut good,
                                b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n",
                            ),
                        )
                        .expect("healthy lane AUTH request");
                        assert!(matches!(
                            TEST.try_run(rt, bad.write_all(DENIED)),
                            Ok(Ok(()))
                        ));
                        let first = TEST
                            .try_run(rt, redis.wait_active())
                            .expect("drive rejected lane")
                            .expect_err("authentication must fail");
                        assert!(matches!(
                            TEST.try_run(rt, good.write_all(b"+OK\r\n")),
                            Ok(Ok(()))
                        ));
                        assert!(rt.drive(fibers::Yield::new()).is_ok());
                        assert!(rt.drive(fibers::Yield::new()).is_ok());
                        let client = dope_fiber::fiber!('_ => async move {
                            assert!(redis.wait_active().await.is_ok());
                            assert!(redis.command::<(), _>(&[b"PING"]).await.is_ok());
                            redis.command::<(), _>(&[b"PING"]).await
                        });
                        let server = dope_fiber::fiber!('_ => async move {
                            common::connect::expect(&mut good, PING).await;
                            assert!(good.write_all(b"+PONG\r\n").await.is_ok());
                            common::connect::expect(&mut good, PING).await;
                            if invalid {
                                assert!(good.write_all(b"?\r\n").await.is_ok());
                            }
                        });
                        let (closed, ()) = TEST
                            .try_run(rt, Join::new(client, server))
                            .expect("drive healthy lane through close");
                        if invalid {
                            assert!(matches!(
                                closed,
                                Err(value::reply::Failure::Control(
                                    cartel_redis::Error::Protocol(_)
                                ))
                            ));
                        } else {
                            assert!(matches!(
                                closed,
                                Err(value::reply::Failure::Control(cartel_redis::Error::Closed(
                                    close::Reason::Remote | close::Reason::Transport
                                )))
                            ));
                        }
                        {
                            let second = rt
                                .drive(TEST.poll_once(redis.wait_active()))
                                .expect("poll rejected lane")
                                .expect("rejection must be ready")
                                .expect_err("authentication failure must persist");
                            assert!(matches!(
                                &second,
                                cartel_redis::Error::Handshake(error)
                                    if error.step == Step::Authenticate
                                        && error.kind == init::Kind::Rejected
                                        && matches!(&error.frame, Ok(frame)
                                            if frame.as_ref() == DENIED)
                            ));
                        }
                        assert!(matches!(
                            &first,
                            cartel_redis::Error::Handshake(error)
                                if error.step == Step::Authenticate
                                    && error.kind == init::Kind::Rejected
                                    && matches!(&error.frame, Ok(frame)
                                        if frame.as_ref() == DENIED)
                        ));
                    },
                )
                .expect("application session");
            },
        );
        reports.events().expect("valid reclaim observations");
    }
}
