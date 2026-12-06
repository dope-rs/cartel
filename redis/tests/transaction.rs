use cartel_redis::{client::conn::tx, transaction, value::reply};
use common::{
    command::Changed,
    session::{CAPACITIES, TRANSACTION, held::Socket as _},
    topology,
};
use dope_test::harness::{
    GUARD,
    peer::{AcceptScript, TcpScript},
};
use std::{num::NonZero, time::Duration};

pub mod common;

#[test]
fn pipelined_transaction() {
    TcpScript::with(
        |socket| {
            socket.read_wait(Some(Duration::from_secs(2))).expect("timeout");
            let mut bytes = [0; 128];
            for &(request, reply) in TRANSACTION {
                socket.exchange(&mut bytes, request, reply).expect("request before queue replies");
            }
        },
        |server| {
            use cartel_redis::client::settings::{Builder, Bulk, Capacities};
            let caps = Capacities {
                inflight: 5,
                response_values: 8,
                response_frame_values: 8,
                request_frame_bytes: TRANSACTION[0].0.len() - 1,
                ..CAPACITIES
            };
            let config = Builder::new(caps).bulk(Bulk::new(1, TRANSACTION[1].0.len())).build().expect("limits");
            let plan = topology::Prepared::try_from((config, server.addr())).expect("topology");
            let reports = plan.run(|rt| {
                let redis = rt.root_client();
                assert!(matches!(
                    rt.drive(transaction!(redis, ping(), ping(), ping(), ping(), ping())),
                    Ok(Err(tx::Error::Exec(reply::Failure::Control(cartel_redis::Error::Reply(
                        dope_fiber::reply::recv::attach::Error::Oversized { requested, capacity }
                    ))))) if requested.get() == 6 && capacity.get() == 5
                ));
                assert!(matches!(
                    rt.drive(transaction!(redis, get(&[0; 128]))),
                    Ok(Err(tx::Error::Exec(reply::Failure::Control(cartel_redis::Error::Request(
                        cartel_redis::request::Error::Capacity(cause)
                    ))))) if cause.into_parts() == (NonZero::new(163).expect("length"), TRANSACTION[1].0.len())
                ));
                let result = rt
                    .drive(transaction!(redis, get(b"a"), incr(b"b"), strlen(b"a"), get(b"c")))
                    .expect("driver");
                let replies = result.as_ref().map_err(|error| match error {
                    tx::Error::Begin(cause) => ("MULTI", None, cause.diagnostic()),
                    tx::Error::Queued { index, cause } => ("QUEUED", Some(*index), cause.diagnostic()),
                    tx::Error::Exec(cause) => ("EXEC", None, cause.diagnostic()),
                }).expect("transaction").as_ref().expect("committed transaction");
                let (first, second, length, last) = replies.decode();
                assert_eq!(first.expect("GET"), Some(b"x".as_slice()));
                assert!(matches!(second, Err(reply::Failure::Server(b"WRONGTYPE integer"))));
                assert!(matches!(length, Err(reply::Failure::Decode(reply::Decode::NegativeInteger(-2)))));
                assert_eq!(last.expect("missing"), None);
                drop(result);

                assert!(matches!(rt.drive(transaction!(redis, get(b"a"))), Ok(Ok(None))));
                let Ok(conn) = rt.drive(redis.connection()).expect("driver") else { panic!("lease") };
                let tx = rt.drive(conn.multi()).expect("driver").map_err(|e| e.kind()).expect("MULTI");
                assert!(matches!(rt.drive(tx.discard()), Ok(Ok(()))));
                assert!(matches!(
                    rt.drive(transaction!(redis, get(b"a"))),
                    Ok(Err(tx::Error::Begin(reply::Failure::Server(error)))) if error.as_ref() == b"NOPERM MULTI"
                ));
            });
            reports.events().expect("reclaim");
            server.finish().expect("peer");
        },
    ).expect("TCP");
}

#[test]
fn closes_dirty_leases() {
    AcceptScript::with(
        |peer| {
            for rejected in [false, true] {
                let socket = peer.accept_in(Some(GUARD))?;
                socket.read_wait(Some(GUARD))?;
                let mut request = [0; 128];
                let (multi, ok) = TRANSACTION[0];
                socket.exchange(&mut request, multi, ok)?;
                if rejected {
                    let body = TRANSACTION[1].0;
                    socket.exchange(&mut request, body, b"+QUEUED\r\n-ERR queued failure\r\n+QUEUED\r\n+QUEUED\r\n-EXECABORT rejected\r\n")?;
                }
                assert_eq!(socket.read(&mut request[..1])?, 0);
            }
            peer.accept_in(Some(GUARD))?.pong()
        },
        |server| {
            let plan = topology::Prepared::try_commands(6, server.addr()).expect("topology");
            let reports = plan.run(|rt| {
                let redis = rt.root_client();
                let Ok(conn) = rt.drive(redis.connection()).expect("driver") else { panic!("lease") };
                let tx = rt.drive(conn.multi()).expect("driver").map_err(|e| e.kind()).expect("MULTI");
                drop(tx);
                let queued = rt.drive(transaction!(redis, get(b"a"), incr(b"b"), strlen(b"a"), get(b"c"))).expect("driver");
                assert!(matches!(queued, Err(tx::Error::Queued { index: 1, cause: reply::Failure::Server(error) })
                    if error.as_ref() == b"ERR queued failure"));
                assert!(matches!(rt.drive(redis.ping()), Ok(Ok(()))));
            });
            reports.events().expect("reclaim");
            assert!(matches!(server.finish(), Ok(Ok(()))));
        },
    ).expect("TCP");
}

#[test]
fn variadic_transactions() {
    TcpScript::with(
        |socket| {
            socket.read_wait(Some(GUARD)).expect("timeout");
            let mut bytes = [0; 128];
            let get: &[u8] = b"*3\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n";
            let set = b"*5\r\n$4\r\nMSET\r\n$1\r\na\r\n$1\r\nx\r\n$1\r\nb\r\n$1\r\ny\r\n";
            let exec = b"*1\r\n$4\r\nEXEC\r\n";
            let rows: &[u8] = b"*2\r\n$1\r\nx\r\n$-1\r\n";
            for (request, reply) in [
                (get, rows),
                TRANSACTION[0],
                (set, b""),
                (exec, b"+QUEUED\r\n*1\r\n+OK\r\n"),
                TRANSACTION[0],
                (set, b""),
                (get, b""),
                (
                    b"*4\r\n$4\r\nHSET\r\n$1\r\nh\r\n$1\r\na\r\n$1\r\nx\r\n",
                    b"",
                ),
                (
                    exec,
                    b"+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n*2\r\n-ERR \xff\r\n-ERR later\r\n",
                ),
            ] {
                socket
                    .exchange(&mut bytes, request, reply)
                    .expect("request");
            }
            socket.write_all(rows).expect("members");
            socket.write_all(b":1\r\n").expect("hash");
        },
        |server| {
            let reports = topology::Prepared::try_commands(5, server.addr())
                .expect("plan")
                .run(|rt| {
                    let redis = rt.root_client();
                    let keys = [b"a".as_slice(), b"b".as_slice()];
                    let pairs = [(keys[0], b"x".as_slice()), (keys[1], b"y".as_slice())];
                    assert!(matches!(rt.drive(redis.wait_active()), Ok(Ok(()))));
                    let result = rt.drive(redis.mget(&keys)).expect("driver");
                    let direct = result.as_ref().map_err(|e| e.diagnostic()).expect("MGET");
                    assert!(direct.iter().eq([Some(b"x".as_slice()), None]));
                    drop(result);
                    let set = rt.drive(transaction!(redis, mset(&pairs))).expect("driver");
                    assert!(matches!(set, Ok(Some(replies)) if replies.decode().0.is_ok()));
                    let fields = Changed {
                        measured: &[[b"q", b"r"]],
                        emitted: &[[b"a", b"x"]],
                    };
                    let Ok(Some(replies)) = rt
                        .drive(transaction!(
                            redis,
                            mset(&pairs),
                            mget(&keys),
                            hset_iter(b"h", NonZero::<usize>::MIN, fields)
                        ))
                        .expect("driver")
                    else {
                        panic!("EXEC")
                    };
                    let (set, get, hash) = replies.decode();
                    assert!(matches!(set, Err(reply::Failure::Server(b"ERR \xff"))));
                    assert_eq!(hash.expect("HSET"), 1);
                    assert!(get.expect("MGET").eq([Some(b"x".as_slice()), None]));
                });
            reports.events().expect("reclaim");
            server.finish().expect("peer");
        },
    )
    .expect("TCP");
}

#[test]
fn rich_program() {
    use cartel_redis::{
        client::settings::{Builder, Capacities},
        value::Event,
    };
    TcpScript::with(
        |socket| {
            socket.read_wait(Some(GUARD)).expect("timeout");
            let (multi, ok) = TRANSACTION[0];
            let mut buffer = [0; 1024];
            socket.exchange(&mut buffer, multi, ok).expect("MULTI");
            let mut received = 0;
            while !buffer[..received].ends_with(b"$4\r\nEXEC\r\n") {
                let n = socket
                    .read(&mut buffer[received..])
                    .expect("transaction body");
                assert!(n > 0);
                received += n;
            }
            for _ in 0..9 {
                socket.write_all(b"+QUEUED\r\n").expect("queued");
            }
            socket
                .write_all(
                    concat!(
                        "*9\r\n",
                        "+hash\r\n",
                        "*2\r\n*1\r\n-ERR first\r\n*2\r\n:7\r\n-ERR later\r\n",
                        "*2\r\n$1\r\nx\r\n$4\r\n1.25\r\n",
                        "*2\r\n*-1\r\n*2\r\n:3\r\n+4.5\r\n",
                        "*3\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n*2\r\n:1\r\n$1\r\nx\r\n*1\r\n*1\r\n:7\r\n",
                        "*1\r\n*1\r\n:7\r\n",
                        "*2\r\n$1\r\n9\r\n*1\r\n$1\r\nk\r\n",
                        "*-1\r\n",
                        "*1\r\n*2\r\n:1\r\n-ERR nested\r\n"
                    )
                    .as_bytes(),
                )
                .expect("EXEC");
        },
        |server| {
            let config = Builder::new(Capacities {
                inflight: 10,
                request_frame_bytes: 1024,
                response_frame_bytes: 1024,
                response_bytes: 1024,
                response_values: 64,
                response_frame_values: 64,
                ..CAPACITIES
            })
            .build()
            .expect("config");
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("plan")
                .run(|rt| {
                    let redis = rt.root_client();
                    let members = [b"a".as_slice(), b"b".as_slice()];
                    let Ok(Some(rows)) = rt
                        .drive(transaction!(
                            redis,
                            key_type(b"k"),
                            ping(),
                            zrange_with_scores(b"z", 0, -1),
                            geo_pos(b"map", &members),
                            geo_pos(b"bad", &members),
                            get(b"bad"),
                            scan_keys(0, None, None),
                            lrange(b"list", 0, -1),
                            acl_get_user(b"user")
                        ))
                        .expect("driver")
                    else {
                        panic!("EXEC")
                    };
                    let (kind, ping, scored, coords, bad, wrong, scan, empty, raw) = rows.decode();
                    assert!(matches!(ping, Err(reply::Failure::Server(b"ERR first"))));
                    for scores in [scored.expect("scores"); 2] {
                        assert!(scores.eq([(b"x".as_slice(), 1.25)]));
                    }
                    for position in [coords.expect("positions"); 2] {
                        assert!(
                            position
                                .map(|point| point.map(|p| (p.longitude, p.latitude)))
                                .eq([None, Some((3.0, 4.5))])
                        );
                    }
                    assert!(matches!(bad, Err(reply::Failure::Number(reply::Number::Float { value: b"x", .. }))));
                    assert!(matches!(wrong, Err(reply::Failure::Decode(reply::Decode::Expected {
                        expected: reply::Expectation::BulkOrNil, actual: reply::Actual::Array { len: 1 },
                    }))));
                    let Event::Array(children) = raw.expect("ACL") else {
                        panic!("ACL array")
                    };
                    assert_eq!(children.len(), 1);
                    let mut child = children.reader();
                    assert!(matches!(child.next_event(), Some(Event::Array(2))));
                    assert!(matches!(child.next_event(), Some(Event::Integer(1))));
                    assert!(matches!(
                        child.next_event(),
                        Some(Event::Error(b"ERR nested"))
                    ));
                    assert!(child.next_event().is_none());
                    let (cursor, keys) = scan.expect("SCAN");
                    assert_eq!(cursor, 9);
                    assert!(keys.eq([[b"k".as_slice()]]));
                    assert_eq!(empty.expect("LRANGE").len(), 0);
                    assert_eq!(kind.expect("TYPE"), b"hash");
                });
            reports.events().expect("reclaim");
            server.finish().expect("peer");
        },
    )
    .expect("TCP");
}
