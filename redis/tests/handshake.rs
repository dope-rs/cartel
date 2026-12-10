use crate::common::connect;
use crate::common::session;
use cartel_redis::protocol::parser::frame::{Plan, Step};
use cartel_redis::protocol::parser::storage;
use cartel_redis::value::reply;
use cartel_redis::{
    client::settings::{self, Builder},
    init,
};
use common::{
    session::{
        BASE,
        held::{self, PING, Socket as _},
        hello::*,
    },
    topology::{self, ReplyError},
};
use dope::core::client::provider::{Bind as _, Setup as _};
use dope::core::executor::task::Join;
use dope::core::executor::{Build as _, session::PROPAGATE};
use dope::manifold::network::listener::topology::Layout;
use dope::{
    core::driver::route::Id,
    manifold::{client::close, network::wire::Identity, timing::Throughput},
};
use dope_test::{
    fibers::{self, TEST},
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;
use std::time::Duration;

pub mod common;

#[test]
fn receives_large_frame() -> Result<(), ReplyError> {
    const BODY: usize = settings::MAX_FRAME_CAPACITY + 1;
    const LIMIT: usize = BODY + 32;
    let config = Builder::new(settings::Capacities {
        response_bytes: LIMIT,
        response_frame_bytes: LIMIT,
        ..session::CAPACITIES
    })
    .frame_limit::<LIMIT>()
    .build()
    .map_err(ReplyError::Config)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            let mut input = [0; PING.len()];
            let head = format!("${BODY}\r\n");
            socket.exchange(&mut input, PING, head.as_bytes())?;
            let block = [b'x'; 16 * 1024];
            for _ in 0..BODY / block.len() {
                socket.write_all(&block)?;
            }
            socket.write_all(b"z\r\n")?;
            socket.wait_closed()
        },
        |server| {
            topology::Prepared::try_new(config, server.addr(), Plan::new())
                .map_err(ReplyError::Topology)?
                .try_run(|runtime, redis, _| {
                    let reply = runtime
                        .drive((), redis.cmd::<cartel_redis::Bytes<'_, '_>>(&[b"PING"]))
                        .expect("drive")
                        .expect("large bulk");
                    assert_eq!(
                        (reply.len(), reply.first(), reply.last()),
                        (BODY, Some(&b'x'), Some(&b'z'))
                    );
                })
                .map_err(ReplyError::Reclaim)?;
            ReplyError::finish(server)
        },
    )?
}

#[test]
fn exclusive_session() -> Result<(), topology::ReplyError<held::Error>> {
    use cartel_redis::value::Event;
    let config = topology::Prepared::config(topology::Prepared::commands(4))?;
    AcceptScript::with(
        |peer| {
            for &script in SESSIONS {
                let socket = peer.accept_in(Some(GUARD))?;
                socket.replies(GUARD, script)?;
                assert_eq!(socket.read(&mut [0])?, 0);
            }
            let socket = peer.accept_in(Some(GUARD))?;
            socket.read_wait(Some(GUARD))?;
            socket.wait_closed()?;
            peer.accept_in(Some(GUARD))?.pong()
        },
        |server| topology::Prepared::session(config, server, |rt, redis, _|
            rt.drive((), dope_fiber::fiber!('_ => async move {
                let mut conn = redis.connection().await.expect("lease");
                drop(conn.select_db(1));
                assert!(matches!(conn.client_set_name(&[b'x'; 129]).await,
                    Err(reply::Failure::Control(cartel_redis::Error::Request(cartel_redis::request::Error::Capacity(_))))));
                for version in [None, Some(2)] {
                    let reply = conn.hello(version).await.expect("HELLO");
                    let Event::Array(array) = reply.value() else { panic!("metadata") };
                    let mut fields = array.reader();
                    assert!(matches!(fields.next_event(), Some(Event::Bulk(b"proto"))));
                    assert!(matches!(fields.next_event(), Some(Event::Integer(2))));
                    assert!(matches!(fields.next_event(), Some(Event::Bulk(b"modules"))));
                    assert!(matches!(fields.next_event(), Some(Event::Array(0))));
                }
                assert!(matches!(conn.hello(Some(9)).await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == b"NOPROTO unsupported protocol version"));
                assert!(matches!(conn.auth_user(b"alice", b"swordfish").await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR invalid credentials"));
                assert!(matches!(conn.select_db(-1).await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR DB index is out of range"));
                drop(conn);
                redis.ping().await.expect("PING");
                let mut conn = redis.connection().await.expect("lease");
                conn.select_db(3).await.expect("SELECT");
                conn.client_set_name(b"worker").await.expect("SETNAME");
                conn.auth(b"secret").await.expect("AUTH");
                let tx = conn.multi().await.expect("MULTI");
                tx.discard().await.expect("DISCARD");
                let mut conn = redis.connection().await.expect("fresh lease");
                assert!(TEST.poll_once(conn.select_db(3)).await.is_none());
                assert!(matches!(conn.auth_user(b"alice", b"swordfish").await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR invalid credentials"));
                drop(conn);
                let mut conn = redis.connection().await.expect("fresh lease");
                let reply = conn.hello(Some(3)).await.expect("RESP3 metadata");
                let Event::Map(map) = reply.value() else { panic!("metadata") };
                let mut fields = map.reader();
                assert!(matches!(fields.next_event(), Some(Event::Bulk(b"modules"))));
                assert!(matches!(fields.next_event(), Some(Event::Array(0))));
                assert!(matches!(fields.next_event(), Some(Event::Bulk(b"proto"))));
                assert!(matches!(fields.next_event(), Some(Event::Integer(3))));
                fields.finish().expect("metadata extent");
                drop(reply);
                drop(conn);
                redis.wait_active().await.expect("fresh RESP2 lane");
                assert_eq!(redis.slices::<u64, false, _>(&[b"cLiEnT"], [b"iD".as_slice()]).await.expect("CLIENT ID"), 71);
                let mut conn = redis.connection().await.expect("raw lease");
                conn.command::<(), _>(&[b"wAtCh", b"a"]).await.expect("WATCH");
                drop(conn);
                let frame = redis.acquire().await.expect("frame");
                assert!(matches!(frame.command::<(), _>(&[b"EXT.call"]).await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == &DENIED[1..DENIED.len()-2]));
                redis.sequence::<(), 0, 1>(&[], 1, std::iter::once([b"MULTI"])).await.expect("MULTI");
                redis.wait_active().await.expect("new lane");
                assert!(TEST.poll_once(redis.cmd::<()>(&[b"CLIENT", b"REPLY", b"OFF"])).await.is_none());
                redis.ping().await.expect("PING");
            })).expect("driver")
        ),
    )?.map(drop)
}

#[test]
fn resp3_before_commands() -> Result<(), ReplyError> {
    use cartel_redis::Value;

    let plan = Plan::new()
        .resp3()
        .user("alice", "swordfish")
        .expect("credentials")
        .select(3);
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            let mut bytes = [0; session::CAPACITIES.request_frame_bytes];
            socket.exchange(&mut bytes, AUTH3, INFO3)?;
            socket.exchange(&mut bytes, b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n", b"+OK\r\n")?;
            socket.exchange(&mut bytes, PING, b">2\r\n+notice\r\n")?;
            socket.read_wait(Some(Duration::from_millis(25)))?;
            assert!(matches!(
                socket.read(&mut [0]),
                Err(dope_test::harness::peer::Error::TimedOut)
            ));
            socket.read_wait(Some(GUARD))?;
            socket.write_all(b"+x\r\n|1\r\n+meta\r\n:1\r\n*6\r\n_\r\n#f\r\n,-1.25\r\n(+18446744073709551616\r\n~1\r\n+item\r\n=7\r\ntxt:abc\r\n")?;
            socket.exchange(&mut bytes, PING, b"!4\r\nERR!\r\n")?;
            socket.exchange(
                &mut bytes,
                b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n",
                b"=7\r\ntxt:abc\r\n",
            )?;
            socket.read_wait(Some(GUARD))?;
            Ok(())
        },
        move |server| {
            topology::Prepared::try_new(
                topology::Prepared::commands(2).build().map_err(ReplyError::Config)?,
                server.addr(),
                plan,
            )
                .map_err(ReplyError::Topology)?
                .try_run(|runtime, redis, _| {
                    runtime.drive((), redis.wait_active()).expect("drive HELLO").expect("admitted");
                    let reply = runtime.drive((), redis.cmd::<Value>(&[b"PING"])).expect("drive reply").expect("reply");
                    let Value::Array(values) = reply else { panic!("array") };
                    assert!(matches!(&values[..], [Value::Nil, Value::Boolean(false), Value::Double(-1.25), Value::BigNumber(n), Value::Set(items), Value::Verbatim(text)]
                        if n.as_ref() == b"+18446744073709551616" && matches!(&items[..], [Value::Status(item)] if item.as_ref() == b"item") && text.as_ref() == b"txt:abc"));
                    assert!(matches!(runtime.drive((), redis.cmd::<()>(&[b"PING"])), Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR!"));
                    let text = runtime.drive((), redis.info(b"server")).expect("drive INFO").expect("INFO");
                    assert_eq!(text.as_ref(), b"abc");
                })
                .map_err(ReplyError::Reclaim)?;
            ReplyError::finish(server)
        },
    )?
}

#[test]
fn reconnect_replays_init() -> Result<(), ReplyError> {
    AcceptScript::with(
        move |peer| {
            {
                let socket = peer.accept()?;
                assert_eq!(socket.read(&mut [0])?, 0, "AUTH needs a free request frame");
            }
            let mut bytes = [0; session::CAPACITIES.request_frame_bytes];
            for epoch in 0..2 {
                let socket = peer.accept()?;
                for &(_, request, reply) in REQUESTS {
                    socket.exchange(&mut bytes, request, reply)?;
                }
                socket.exchange(&mut bytes, PING, b"+PONG\r\n")?;
                if epoch == 0 {
                    socket.exchange(&mut bytes, PING, b"")?;
                } else {
                    socket.read_wait(Some(GUARD))?;
                    assert_eq!(socket.read(&mut [0])?, 0, "replacement connection EOF");
                }
            }
            Ok(())
        },
        |server| {
            let scope = *b"scope";
            let args = [scope.as_slice()];
            topology::Prepared::try_new(
                BASE.window(Positive::from_millis::<25>())
                    .build()
                    .map_err(ReplyError::Config)?,
                server.addr(),
                Verify(&args).try_plan().expect("connection initialization"),
            )
            .map_err(ReplyError::Topology)?
            .try_run(|runtime, redis, _| {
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
                            )), "unexpected init failure: {error:?}");
                            fibers::Yield::new().await;
                        }
                    }),
                )
                .expect("request capacity recovery must reconnect");
                assert!(matches!(
                    runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                    Ok(Ok(_))
                ));
                assert!(
                    matches!(
                        runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                        Ok(Err(reply::Failure::Control(cartel_redis::Error::Closed(
                            close::Reason::Remote
                        ))))
                    ),
                    "the unanswered PING must observe the peer EOF"
                );
                runtime
                    .drive((), redis.wait_active())
                    .expect("drive replacement connection")
                    .expect("replacement handshake");
                assert!(matches!(
                    runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                    Ok(Ok(_))
                ));
            })
            .map_err(ReplyError::Reclaim)?;
            ReplyError::finish(server)
        },
    )?
}

#[test]
fn rejection_stops_init() -> Result<(), ReplyError> {
    let cases = &[
        (Step::Authenticate, REJECTED, Some(init::Kind::Rejected)),
        (Step::Hello, REJECTED, Some(init::Kind::Rejected)),
        (
            Step::Hello,
            b"%1\r\n+proto\r\n:2\r\n",
            Some(init::Kind::Unexpected),
        ),
        (Step::Select, REJECTED, Some(init::Kind::Rejected)),
        (Step::SetClientName, REJECTED, Some(init::Kind::Rejected)),
        (Step::Select, b":00017\r\n", Some(init::Kind::Unexpected)),
        (Step::Eval, REJECTED, Some(init::Kind::Rejected)),
        (Step::Eval, b"+OK\r\n", Some(init::Kind::Unexpected)),
        (Step::Eval, b":8\r\n", None),
    ];
    let config = Builder::new(settings::Capacities {
        inflight: 3,
        response_values: 3,
        response_frame_values: 3,
        ..session::CAPACITIES
    })
    .window(Positive::from_secs::<5>())
    .build()
    .map_err(ReplyError::Config)?;
    AcceptScript::with(
        |peer| {
            let mut bytes = [0; session::CAPACITIES.request_frame_bytes];
            for &(expected, response, _) in cases {
                let socket = peer.accept()?;
                let mut requests = REQUESTS.iter();
                let rejected = if expected == Step::Hello {
                    AUTH3
                } else {
                    loop {
                        let &(step, request, reply) =
                            requests.next().expect("rejected stage was not reached");
                        if step == expected {
                            break request;
                        }
                        socket.exchange(&mut bytes, request, reply)?;
                    }
                };
                socket.exchange(&mut bytes, rejected, response)?;
                socket.read_wait(Some(GUARD))?;
                assert_eq!(
                    socket.read(&mut [0])?,
                    0,
                    "a command followed rejected {expected:?}"
                );
            }
            Ok(())
        },
        |server| {
            let scope = *b"scope";
            let args = [scope.as_slice()];
            let address = server.addr();
            for &(expected, response, kind) in cases {
                let init = Verify(&args).try_plan().expect("connection initialization");
                let init = if expected == Step::Hello {
                    init.resp3()
                } else {
                    init
                };
                topology::Prepared::try_new(config, address, init)
                    .map_err(ReplyError::Topology)?
                    .try_run(|runtime, redis, _| {
                        let first = runtime.drive((), redis.command::<(), _>(&[b"PING"]))
                            .expect("drive queued command before initialization");
                        runtime.drive((), dope_fiber::fiber!('_ => async move {
                            fibers::Yield::new().await;
                            fibers::Yield::new().await;
                        })).expect("yield rejected connection");
                        let second = runtime.drive((), redis.wait_active())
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
                            assert!(matched, "initialization failure: {failure:?}");
                        }
                    })
                    .map_err(ReplyError::Reclaim)?;
            }
            ReplyError::finish(server)
        },
    )?
}

#[test]
fn lane_failure_survives() {
    use dope::core::driver::settings::claim;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener},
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
        let node = topology::Prepared::try_node(config, addr, init).expect("Redis plan");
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
                let mut parser = storage::Storage::default();
                let (port, node) = node.prepare(&mut parser, core.driver()).expect("Redis port");
                let host = port.bind(node, core.driver()).expect("Redis connector");
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let app = connect::App::try_listen::<2>(host, &port, bound, &watch, core.driver())
                    .expect("install peer");
                let peer = app.listener.handle();
                PROPAGATE.run(core, app, GUARD, |rt| {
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
                    assert!(rt.drive((), fibers::Yield::new()).is_ok());
                    assert!(rt.drive((), fibers::Yield::new()).is_ok());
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
                        .drive((), TEST.poll_once(redis.wait_active()))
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
