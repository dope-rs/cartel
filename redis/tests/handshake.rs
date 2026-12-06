use crate::common::connect;
use crate::common::session;
use cartel_redis::client;
use cartel_redis::client::plan;
use cartel_redis::protocol::parser::frame::{Plan, Step};
use cartel_redis::protocol::parser::storage;
use cartel_redis::value::reply;
use cartel_redis::{
    client::settings::{self, Builder},
    init,
};
use common::{
    session::{BASE, held::PING, hello::*},
    topology,
};
use dope::core::executor::task::Join;
use dope::core::executor::{Build as _, session::PROPAGATE};
use dope::manifold;
use dope::manifold::network::listener::topology::Layout;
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
use std::pin::pin;

type Env = Bundle<Tcp, Identity, Throughput>;

pub mod common;

#[test]
fn exclusive_session() {
    use cartel_redis::value::Event;
    use common::session::held::Socket as _;
    AcceptScript::with(
        |peer| {
            for &script in SESSIONS {
                let socket = peer.accept_in(Some(GUARD))?;
                socket.read_wait(Some(GUARD))?;
                let mut bytes = [0; 128];
                for &(request, reply) in script {
                    let received = &mut bytes[..request.len()];
                    socket.read_exact(received)?;
                    assert_eq!(received, request);
                    socket.write_all(reply)?;
                }
                assert_eq!(socket.read(&mut bytes[..1])?, 0);
            }
            let socket = peer.accept_in(Some(GUARD))?;
            socket.read_wait(Some(GUARD))?;
            socket.wait_closed()?;
            peer.accept_in(Some(GUARD))?.pong()
        },
        |server| {
            let reports = topology::Prepared::try_commands(4, server.addr()).expect("topology").run(|rt| {
                let redis = rt.root_client();
                let mut conn = rt.drive(redis.connection()).expect("driver").ok().expect("lease");
                drop(conn.select_db(1));
                assert!(matches!(rt.drive(conn.client_set_name(&[b'x'; 129])),
                    Ok(Err(reply::Failure::Control(cartel_redis::Error::Request(cartel_redis::request::Error::Capacity(_)))))));
                for version in [None, Some(2)] {
                    let reply = rt.drive(conn.hello(version)).expect("driver").ok().expect("HELLO");
                    let Event::Array(array) = reply.value() else { panic!("metadata") };
                    let mut fields = array.reader();
                    assert!(matches!(fields.next_event(), Some(Event::Bulk(b"proto"))));
                    assert!(matches!(fields.next_event(), Some(Event::Integer(2))));
                    assert!(matches!(fields.next_event(), Some(Event::Bulk(b"modules"))));
                    assert!(matches!(fields.next_event(), Some(Event::Array(0))));
                }
                assert!(matches!(rt.drive(conn.hello(Some(9))),
                    Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"NOPROTO unsupported protocol version"));
                assert!(matches!(rt.drive(conn.auth_user(b"alice", b"swordfish")),
                    Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR invalid credentials"));
                drop(conn);
                assert!(matches!(rt.drive(redis.ping()), Ok(Ok(()))));
                let mut conn = rt.drive(redis.connection()).expect("driver").ok().expect("lease");
                assert!(matches!(rt.drive(conn.select_db(3)), Ok(Ok(()))));
                assert!(matches!(rt.drive(conn.client_set_name(b"worker")), Ok(Ok(()))));
                assert!(matches!(rt.drive(conn.auth(b"secret")), Ok(Ok(()))));
                let tx = rt.drive(conn.multi()).expect("driver").ok().expect("MULTI");
                assert!(matches!(rt.drive(tx.discard()), Ok(Ok(()))));
                let mut conn = rt.drive(redis.connection()).expect("driver").ok().expect("fresh lease");
                assert!(rt.drive(TEST.poll_once(conn.select_db(3))).expect("driver").is_none());
                assert!(matches!(rt.drive(conn.auth_user(b"alice", b"swordfish")),
                    Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR invalid credentials"));
                drop(conn);
                let mut conn = rt.drive(redis.connection()).expect("driver").ok().expect("fresh lease");
                assert!(matches!(rt.drive(conn.hello(Some(3))),
                    Ok(Err(reply::Failure::Control(cartel_redis::Error::Protocol(
                        cartel_redis::protocol::Error::Marker { offset: 0, actual: b'%' }))))));
                drop(conn);
                TEST.try_run(rt, dope_fiber::fiber!('_ => async move {
                    while let Err(cause) = redis.wait_active().await {
                        assert!(matches!(cause, cartel_redis::Error::Protocol(
                            cartel_redis::protocol::Error::Marker { offset: 0, actual: b'%' }
                        )));
                        fibers::Yield::new().await;
                    }
                })).expect("replacement generation");
                assert!(matches!(rt.drive(redis.slices::<u64, false, _>(&[b"cLiEnT"], [b"iD".as_slice()])), Ok(Ok(71))));
                let mut conn = rt.drive(redis.connection()).expect("driver").ok().expect("raw lease");
                assert!(matches!(rt.drive(conn.command::<(), _>(&[b"wAtCh", b"a"])), Ok(Ok(()))));
                drop(conn);
                let frame = rt.drive(redis.acquire()).expect("driver").ok().expect("frame");
                assert!(matches!(rt.drive(frame.command::<(), _>(&[b"EXT.call"])),
                    Ok(Err(reply::Failure::Server(value))) if value.as_ref() == &DENIED[1..DENIED.len()-2]));
                assert!(matches!(rt.drive(redis.sequence::<(), 0, 1>(&[], 1, std::iter::once([b"MULTI"]))), Ok(Ok(()))));
                rt.drive(redis.wait_active()).expect("driver").ok().expect("new lane");
                assert!(rt.drive(TEST.poll_once(redis.cmd::<()>(&[b"CLIENT", b"REPLY", b"OFF"]))).expect("poll").is_none());
                assert!(matches!(rt.drive(redis.ping()), Ok(Ok(()))));
            });
            reports.events().expect("reclaim");
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("TCP");
}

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
                    {
                        let mut bytes = vec![0; request.len()];
                        socket.read_exact(&mut bytes)?;
                        assert_eq!(bytes, request, "{step:?}");
                    }
                    socket.write_all(if step == Step::Eval {
                        b":0\r\n"
                    } else {
                        b"+OK\r\n"
                    })?;
                }
                let mut ping = [0; PING.len()];
                socket.read_exact(&mut ping)?;
                assert_eq!(ping.as_slice(), PING);
                socket.write_all(b"+PONG\r\n")?;
                if epoch == 0 {
                    socket.read_exact(&mut ping)?;
                    assert_eq!(ping.as_slice(), PING, "unanswered request at peer EOF");
                } else {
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
            let prepared = topology::Prepared::try_new(
                BASE.window(Positive::from_millis::<25>())
                    .build()
                    .expect("valid redis configuration"),
                server.addr(),
                init,
            )
            .expect("topology fixture completed")
            .into_parts();
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            ().run(
                prepared.0,
                (),
                prepared.1,
                &mut reports,
                |node, _, core| {
                    let client::Node {
                        config,
                        set,
                        plan,
                        init,
                    } = node;
                    let mut parser = storage::Storage::default();
                    let root =
                        cartel_redis::Port::<0>::try_new(&config, &mut parser, core.driver())
                            .map_err(manifold::BuildError::Factory)?;
                    let root = pin!(root);
                    let root = root.as_ref().get_ref();
                    let host = root
                        .try_bind::<Env, _, _, _>(&config, init, plan, set, core.driver())
                        .map_err(manifold::BuildError::Create)?;
                    Ok::<_, manifold::BuildError<plan::Error>>({
                        PROPAGATE.run_for(core, host, GUARD, |runtime| {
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
                                    Err(reply::Failure::Control(cartel_redis::Error::Request(
                                        cartel_redis::request::Error::Entries { .. }
                                    )))
                                ));
                            }
                            TEST.try_run(
                                runtime,
                                dope_fiber::fiber!('_ => async move {
                                    while let Err(error) = redis.wait_active().await {
                                        assert!(matches!(&error, cartel_redis::Error::Request(
                                            cartel_redis::request::Error::Entries { .. }
                                        )), "unexpected init failure: {:?}", error.diagnostic());
                                        fibers::Yield::new().await;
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
                                    Ok(Err(reply::Failure::Control(cartel_redis::Error::Closed(
                                        close::Reason::Remote
                                    ))))
                                ),
                                "the unanswered PING must observe the peer EOF"
                            );
                            runtime
                                .drive(redis.wait_active())
                                .expect("drive replacement connection")
                                .as_ref()
                                .map_err(cartel_redis::Error::diagnostic)
                                .expect("replacement handshake");
                            assert!(matches!(
                                runtime.drive(redis.command::<(), _>(&[b"PING"])),
                                Ok(Ok(_))
                            ));
                        })
                    })
                },
                |native| native.expect("native runtime"),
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
                    {
                        let mut bytes = vec![0; request.len()];
                        socket.read_exact(&mut bytes)?;
                        assert_eq!(bytes, request, "{step:?}");
                    }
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
                    ..session::CAPACITIES
                })
                .window(Positive::from_secs::<5>())
                .build()
                .expect("queued command and initialization frames");
                let prepared = topology::Prepared::try_new(
                    config,
                    server.addr(),
                    init,
                )
                .expect("topology fixture completed").into_parts();
                let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
                ().run(
                    prepared.0,
                    (),
                    (prepared.1, expected, response, kind),
                    &mut reports,
                    |(node, expected, response, kind), _, core| {
                        {
                            let client::Node { config, set, plan, init } = node;
                            let mut parser = storage::Storage::default();
                            let root = cartel_redis::Port::<0>::try_new(&config, &mut parser, core.driver())
                                .map_err(manifold::BuildError::Factory)?;
                            let root = pin!(root);
                            let root = root.as_ref().get_ref();
                            let host = root
                                .try_bind::<Env, _, _, _>(&config, init, plan, set, core.driver())
                                .map_err(manifold::BuildError::Create)?;
                            Ok::<_, manifold::BuildError<plan::Error>>({
                                PROPAGATE.run_for(core, host, GUARD, |runtime| {
                                    let redis = runtime.root_client();
                                    let first = runtime.drive(redis.command::<(), _>(&[b"PING"]))
                                        .expect("drive queued command before initialization");
                                    runtime.drive(dope_fiber::fiber!('_ => async move {
                                        fibers::Yield::new().await;
                                        fibers::Yield::new().await;
                                    })).expect("yield rejected connection");
                                    let second = runtime.drive(redis.wait_active())
                                        .expect("drive repeated failure")
                                        .map_err(reply::Failure::Control);
                                    for result in [first, second] {
                                        let Err(failure) = result else { panic!("initialization must fail"); };
                                        let matched = match (kind, &failure) {
                                            (Some(kind), reply::Failure::Control(cartel_redis::Error::Handshake(error))) =>
                                                error.step == expected && error.kind == kind
                                                    && matches!(&error.frame, Ok(frame) if frame.as_ref() == response),
                                            (None, reply::Failure::Control(cartel_redis::Error::InitReply(init::Mismatch { expected: 0, actual: 8 }))) => true,
                                            _ => false,
                                        };
                                        assert!(matched, "initialization failure: {:?}", failure.diagnostic());
                                    }
                                })
                            })
                        }
                    },
                    |native| native.expect("native runtime"),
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
        let node = plan::Plan::<0>::new(config)
            .assemble::<Env, _, _, _>(
                snapshot,
                settings::DEFAULT_BACKOFF,
                settings::DEFAULT_BACKOFF_MAXIMUM,
                init,
            )
            .expect("Redis plan");
        let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<2>(), Identity);
        let layout = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<2>());
        let layout = claim::Needs::from_tree(&(&node, &layout))
            .and_then(|needs| needs.resolve::<Throughput>())
            .expect("topology");
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        ().run(
            layout,
            (),
            (node, peer, bound, invalid),
            &mut reports,
            |(node, peer, bound, invalid), _, core| {
                let client::Node {
                    config,
                    set,
                    plan,
                    init,
                } = node;
                let mut parser = storage::Storage::default();
                let root = cartel_redis::Port::try_new(&config, &mut parser, core.driver())
                    .expect("Redis port");
                let root = pin!(root);
                let root = root.as_ref().get_ref();
                let host = root
                    .try_bind::<Env, _, _, _>(&config, init, plan, set, core.driver())
                    .expect("Redis connector");
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let app = connect::App::try_listen::<2>(host, &port, bound, &watch, core.driver())
                    .expect("install peer");
                let peer = app.listener.handle();
                PROPAGATE.run_for(core, app, GUARD, |rt| {
                    let redis = rt.client(connect::App::connector);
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
                    for (lane, io) in [("bad", &mut bad), ("healthy", &mut good)] {
                        let read = TEST.try_run(rt, connect::Request(connect::PASSWORD).try_read(io));
                        assert!(matches!(read, Ok(Ok(()))), "{lane} lane AUTH request");
                    }
                    assert!(matches!(
                        TEST.try_run(rt, bad.write_all(DENIED)),
                        Ok(Ok(()))
                    ));
                    let first = TEST
                        .try_run(rt, redis.wait_active())
                        .expect("drive rejected lane");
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
                        assert!(connect::Request(PING).try_read(&mut good).await.is_ok(), "peer read");
                        assert!(good.write_all(b"+PONG\r\n").await.is_ok());
                        assert!(connect::Request(PING).try_read(&mut good).await.is_ok(), "peer read");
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
                            Err(reply::Failure::Control(cartel_redis::Error::Protocol(_)))
                        ));
                    } else {
                        assert!(matches!(
                            closed,
                            Err(reply::Failure::Control(cartel_redis::Error::Closed(
                                close::Reason::Remote | close::Reason::Transport
                            )))
                        ));
                    }
                    let second = rt
                        .drive(TEST.poll_once(redis.wait_active()))
                        .expect("poll rejected lane")
                        .expect("rejection must be ready");
                    for result in [second, first] {
                        assert!(matches!(
                            result,
                            Err(cartel_redis::Error::Handshake(error))
                                if error.step == Step::Authenticate
                                    && error.kind == init::Kind::Rejected
                                    && matches!(&error.frame, Ok(frame)
                                        if frame.as_ref() == DENIED)
                        ));
                    }
                })
                .expect("application session");
            },
            |native| native.expect("native runtime"),
        );
        reports.events().expect("valid reclaim observations");
    }
}
