use crate::common::{Probe as _, Yield, connect, session};
use cartel_redis::client::ops::{Server, Session};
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
    topology::{Prepared, ReplyError},
};
use dope::core::client::provider::{Bind as _, Setup as _};
use dope::core::executor::session::PROPAGATE;
use dope::manifold::{client::close, timing::Throughput};
use dope_fiber::{
    session::Drive as _,
    task::{Join, Task, wait},
};
use dope_test::{
    harness::{Executor, GUARD, peer::AcceptScript},
    turn::TEST,
};
use o3::base::time::Positive;
use std::{iter, time::Duration};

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
            Prepared::session(config, server, |runtime, redis, _| {
                let ping = redis.cmd::<cartel_redis::Bytes<'_, '_>>(&[b"PING"]);
                let reply = Prepared::ok(runtime.drive((), ping).expect("drive"));
                assert_eq!(
                    (reply.len(), reply.first(), reply.last()),
                    (BODY, Some(&b'x'), Some(&b'z'))
                );
            })
        },
    )?
    .map(drop)
}

#[test]
fn exclusive_session() -> Result<(), ReplyError<held::Error>> {
    use cartel_redis::value::Event;
    let config = Prepared::config(Prepared::commands(4))?;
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
        |server| Prepared::session(config, server, |rt, redis, _|
            rt.drive((), dope_fiber::fiber!('_ => async move {
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("lease: {:?}", e.diagnostic()));
                drop(conn.select_db(1));
                assert!(matches!(conn.client_set_name(&[b'x'; 129]).await,
                    Err(reply::Failure::Control(cartel_redis::Error::Request(cartel_redis::request::Error::Capacity(_))))));
                for version in [None, Some(2)] {
                    let reply = Prepared::ok(conn.hello(version).await);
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
                Prepared::ok(redis.ping().await);
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("lease: {:?}", e.diagnostic()));
                Prepared::ok(conn.select_db(3).await);
                Prepared::ok(conn.client_set_name(b"worker").await);
                Prepared::ok(conn.auth(b"secret").await);
                let tx = Prepared::ok(conn.multi().await);
                Prepared::ok(tx.discard().await);
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("fresh lease: {:?}", e.diagnostic()));
                assert!(TEST.poll_once(conn.select_db(3)).await.is_none());
                assert!(matches!(conn.auth_user(b"alice", b"swordfish").await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR invalid credentials"));
                drop(conn);
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("fresh lease: {:?}", e.diagnostic()));
                let reply = Prepared::ok(conn.hello(Some(3)).await);
                let Event::Map(map) = reply.value() else { panic!("metadata") };
                let mut fields = map.reader();
                assert!(matches!(fields.next_event(), Some(Event::Bulk(b"modules"))));
                assert!(matches!(fields.next_event(), Some(Event::Array(0))));
                assert!(matches!(fields.next_event(), Some(Event::Bulk(b"proto"))));
                assert!(matches!(fields.next_event(), Some(Event::Integer(3))));
                fields.finish().expect("metadata extent");
                drop(reply);
                drop(conn);
                redis.wait_active().await
                    .unwrap_or_else(|e| panic!("fresh RESP2 lane: {:?}", e.diagnostic()));
                assert_eq!(
                    Prepared::ok(redis.slices::<u64, false, _>(&[b"cLiEnT"], [b"iD".as_slice()]).await),
                    71
                );
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("raw lease: {:?}", e.diagnostic()));
                Prepared::ok(conn.command::<(), _>(&[b"wAtCh", b"a"]).await);
                drop(conn);
                let frame = redis.acquire().await
                    .unwrap_or_else(|e| panic!("frame: {:?}", e.diagnostic()));
                assert!(matches!(frame.command::<(), _>(&[b"EXT.call"]).await,
                    Err(reply::Failure::Server(value)) if value.as_ref() == &DENIED[1..DENIED.len()-2]));
                Prepared::ok(redis.sequence::<(), 0, 1>(&[], 1, iter::once([b"MULTI"])).await);
                redis.wait_active().await
                    .unwrap_or_else(|e| panic!("new lane: {:?}", e.diagnostic()));
                assert!(TEST.poll_once(redis.cmd::<()>(&[b"CLIENT", b"REPLY", b"OFF"])).await.is_none());
                Prepared::ok(redis.ping().await);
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
            socket.exchange(&mut bytes, SELECT, b"+OK\r\n")?;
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
            Prepared::try_new(
                Prepared::config(Prepared::commands(2))?,
                server.addr(),
                plan,
            )
                .map_err(ReplyError::Topology)?
                .try_run(|runtime, redis, _| {
                    runtime.drive((), redis.wait_active()).expect("drive HELLO")
                        .unwrap_or_else(|e| panic!("admitted: {:?}", e.diagnostic()));
                    let reply = Prepared::ok(runtime.drive((), redis.cmd::<Value>(&[b"PING"])).expect("drive reply"));
                    let Value::Array(values) = reply else { panic!("array") };
                    assert!(matches!(&values[..], [Value::Nil, Value::Boolean(false), Value::Double(-1.25), Value::BigNumber(n), Value::Set(items), Value::Verbatim(text)]
                        if n.as_ref() == b"+18446744073709551616" && matches!(&items[..], [Value::Status(item)] if item.as_ref() == b"item") && text.as_ref() == b"txt:abc"));
                    assert!(matches!(runtime.drive((), redis.cmd::<()>(&[b"PING"])), Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR!"));
                    let text = Prepared::ok(runtime.drive((), redis.info(b"server")).expect("drive INFO"));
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
            Prepared::try_new(
                Prepared::config(BASE.window(Positive::from_millis::<25>()))?,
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
                            )), "unexpected init failure: {:?}", error.diagnostic());
                            Yield::new().await;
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
                    .unwrap_or_else(|e| panic!("replacement handshake: {:?}", e.diagnostic()));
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
                Prepared::try_new(config, address, init)
                    .map_err(ReplyError::Topology)?
                    .try_run(|runtime, redis, _| {
                        let first = runtime.drive((), redis.command::<(), _>(&[b"PING"]))
                            .expect("drive queued command before initialization");
                        runtime.drive((), dope_fiber::fiber!('_ => async move {
                            Yield::new().await;
                            Yield::new().await;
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
                            assert!(matched, "initialization failure: {:?}", failure.diagnostic());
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
    use dope::{
        core::{driver::route::table::conn::Capacity, io::socket},
        manifold::network::listener,
        net::tcp::Tcp,
    };

    let one = Builder::new(settings::Capacities {
        admission_waiters: 1,
        inflight: 1,
        response_values: 1,
        response_frame_values: 1,
        ..session::CAPACITIES
    })
    .window(Positive::from_millis::<1_000>())
    .build()
    .expect("one lane");
    let two = Builder::new(settings::Capacities {
        connections: 2,
        response_bytes: 256,
        response_values: 4,
        ..session::CAPACITIES
    })
    .window(Positive::from_millis::<25>())
    .build()
    .expect("two lanes");
    for (config, cap, invalid) in [
        (one, Capacity::fixed::<1>(), None),
        (two, Capacity::fixed::<2>(), Some(false)),
        (two, Capacity::fixed::<2>(), Some(true)),
    ] {
        let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let addr = bound.local_addr();
        let init = Plan::new().password("secret").expect("AUTH plan");
        let node = Prepared::try_node(config, addr, init).expect("Redis plan");
        let connect::Peer(layout, peer, mut reports) =
            connect::Peer::try_new::<Throughput>(&node, cap).expect("topology");
        Executor((), layout)
            .try_run(&mut reports, |core, (db, net): &mut (_, ()), seed| {
                let (routes, route) = seed.split().1.split();
                let grant = (routes.split().1.rank::<1>(), net);
                let mut parser = storage::Storage::default();
                let (port, pending) = node
                    .prepare(&mut parser, core.driver(), route.rank::<0>())
                    .expect("Redis port");
                let host = port
                    .bind((pending, db), core.driver())
                    .expect("Redis connector");
                let port = peer
                    .try_build(core.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let app = connect::App::try_listen::<Tcp, _>(
                    host, &port, bound, &watch, core.driver(), grant,
                )
                .expect("install peer");
                let peer = app.listener.handle();
                PROPAGATE.run(core, app, GUARD, |rt| {
                    let redis = rt.client(connect::App::connector);
                    let mut first = TEST
                        .try_run(rt, peer.accept())
                        .expect("first accept driver")
                        .ok()
                        .expect("first connection");
                    let mut healthy = if invalid.is_some() {
                        Some(TEST.try_run(rt, peer.accept())
                            .expect("healthy lane accept driver")
                            .ok()
                            .expect("healthy lane connection"))
                    } else {
                        None
                    };
                    for io in iter::once(&mut first).chain(healthy.as_mut()) {
                        let read = TEST.try_run(rt, connect::Request(connect::PASSWORD).try_read(io));
                        assert!(matches!(read, Ok(Ok(()))), "AUTH request");
                    }
                    let Some(mut good) = healthy else {
                        let mut held = Box::pin(Task::new(redis.wait_active()));
                        assert!(rt.drive((), TEST.poll_once(held.as_mut()))
                            .expect("poll original waiter").is_none());
                        assert!(matches!(
                            TEST.try_run(rt, redis.wait_active()),
                            Ok(Err(cartel_redis::Error::Wait(wait::Error::QueueFull { capacity, .. })))
                                if capacity == wait::Capacity::new(1)
                        ));
                        drop(held);
                        let mut next = Box::pin(Task::new(redis.wait_active()));
                        assert!(rt.drive((), TEST.poll_once(next.as_mut()))
                            .expect("poll replacement waiter").is_none());
                        assert!(matches!(TEST.try_run(rt, first.write_all(b"+OK\r\n")), Ok(Ok(()))));
                        let result = TEST.try_run(rt, next.as_mut());
                        drop(next);
                        assert!(matches!(result, Ok(Ok(()))));
                        return;
                    };
                    assert!(matches!(
                        TEST.try_run(rt, first.write_all(DENIED)),
                        Ok(Ok(()))
                    ));
                    let first = TEST
                        .try_run(rt, redis.wait_active())
                        .expect("drive rejected lane");
                    assert!(matches!(
                        TEST.try_run(rt, good.write_all(b"+OK\r\n")),
                        Ok(Ok(()))
                    ));
                    assert!(rt.drive((), Yield::new()).is_ok());
                    assert!(rt.drive((), Yield::new()).is_ok());
                    let client = dope_fiber::fiber!('_ => async move {
                        assert!(redis.wait_active().await.is_ok());
                        assert!(redis.command::<(), _>(&[b"PING"]).await.is_ok());
                        redis.command::<(), _>(&[b"PING"]).await
                    });
                    let server = dope_fiber::fiber!('_ => async move {
                        assert!(connect::Request(PING).try_read(&mut good).await.is_ok(), "peer read");
                        assert!(good.write_all(b"+PONG\r\n").await.is_ok());
                        assert!(connect::Request(PING).try_read(&mut good).await.is_ok(), "peer read");
                        if invalid == Some(true) {
                            assert!(good.write_all(b"?\r\n").await.is_ok());
                        }
                    });
                    let (closed, ()) = TEST
                        .try_run(rt, Join::new(client, server))
                        .expect("drive healthy lane through close");
                    let failure = closed.err().expect("PING must fail on EOF or invalid reply");
                    assert!(
                        matches!(
                            (invalid, &failure),
                            (Some(true), reply::Failure::Control(cartel_redis::Error::Protocol(_)))
                                | (Some(false), reply::Failure::Control(cartel_redis::Error::Closed(
                                    close::Reason::Remote | close::Reason::Transport
                                )))
                        ),
                        "invalid={invalid:?} {:?}", failure.diagnostic()
                    );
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
            })
            .expect("native runtime");
        reports.events().expect("valid reclaim observations");
    }
}
