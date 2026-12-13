use cartel_redis::client::ops::{Server, Sets, Strings};
use cartel_redis::client::settings::{Builder, Bulk, Capacities};
use cartel_redis::{Value, client::conn::tx, protocol, transaction, value::reply};
use common::{
    command::Changed,
    session::{
        self, CAPACITIES, MULTI, TRANSACTION,
        held::{self, Socket as _},
    },
    topology::{Prepared, ReplyError},
};
use dope_fiber::session::Drive as _;
use dope_test::harness::{GUARD, peer::AcceptScript};
use std::{net::Shutdown, num::NonZero, time::Duration};

pub mod common;

#[test]
fn pipelined_transaction() -> Result<(), ReplyError> {
    let config = Builder::new(Capacities {
        inflight: 5,
        response_values: 8,
        response_frame_values: 8,
        request_frame_bytes: MULTI.0.len() - 1,
        ..CAPACITIES
    })
    .bulk(Bulk::new(1, TRANSACTION[1].0.len()));
    let config = Prepared::config(config)?;
    AcceptScript::with(
        |peer| peer.accept()?.replies(Duration::from_secs(2), TRANSACTION),
        |server| Prepared::session(config, server, |rt, redis, _| rt.drive((), dope_fiber::fiber!('_ => async move {
            assert!(matches!(
                redis.transaction(session::five_pings()).await,
                Err(tx::Error::Exec(reply::Failure::Control(cartel_redis::Error::Reply(
                    dope_fiber::reply::recv::attach::Error::Oversized { requested, capacity }
                )))) if requested.get() == 6 && capacity.get() == 5
            ));
            assert!(matches!(
                redis.transaction(session::read(&[0; 128])).await,
                Err(tx::Error::Exec(reply::Failure::Control(cartel_redis::Error::Request(
                    cartel_redis::request::Error::Capacity(cause)
                )))) if cause.into_parts() == (NonZero::new(163).expect("length"), TRANSACTION[1].0.len())
            ));
            let replies = redis.transaction(session::mixed()).await
                .unwrap_or_else(|e| panic!("transaction: {:?}", e.diagnostic()))
                .expect("committed transaction");
            let (first, second, length, last) = replies.decode();
            assert_eq!(first.expect("GET"), Some(b"x".as_slice()));
            assert!(matches!(second, Err(reply::Failure::Server(b"WRONGTYPE integer"))));
            assert!(matches!(length, Err(reply::Failure::Decode(reply::Decode::NegativeInteger(-2)))));
            assert_eq!(last.expect("missing"), None);
            drop(replies);

            assert!(matches!(redis.transaction(session::read(b"a")).await, Ok(None)));
            let conn = redis.connection().await.unwrap_or_else(|e| panic!("lease: {:?}", e.diagnostic()));
            let tx = Prepared::ok(conn.multi().await);
            Prepared::ok(tx.discard().await);
            assert!(matches!(
                redis.transaction(session::read(b"a")).await,
                Err(tx::Error::Begin(reply::Failure::Server(error))) if error.as_ref() == b"NOPERM MULTI"
            ));
            Prepared::ok(redis.ping().await);
        })).expect("driver")),
    )?.map(drop)
}

#[test]
fn closes_dirty_leases() -> Result<(), ReplyError> {
    let config = Prepared::config(Prepared::commands(6))?;
    AcceptScript::with(
        |peer| {
            let mixed = TRANSACTION[1].0;
            for script in [
                &[MULTI][..],
                &[MULTI, (mixed, b"+QUEUED\r\n-ERR queued failure\r\n+QUEUED\r\n+QUEUED\r\n-EXECABORT rejected\r\n")],
                &[MULTI, (mixed, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*-1\r\n")],
            ] {
                let socket = peer.accept_in(Some(GUARD))?;
                socket.replies(GUARD, script)?;
                assert_eq!(socket.read(&mut [0])?, 0);
            }
            let socket = peer.accept_in(Some(GUARD))?;
            let ping = (held::PING, b"+QUEUED\r\n".as_slice());
            socket.replies(GUARD, &[ping, MULTI, (TRANSACTION[3].0, b"+QUEUED\r\n*1\r\n")])?;
            socket.write_all(b"$3\r\nx")?;
            socket.shutdown(Shutdown::Write)?;
            assert_eq!(socket.read(&mut [0])?, 0);
            Ok(())
        },
        |server| Prepared::session(config, server, |rt, redis, _| rt.drive((), dope_fiber::fiber!('_ => async move {
            let conn = redis.connection().await.unwrap_or_else(|e| panic!("lease: {:?}", e.diagnostic()));
            drop(Prepared::ok(conn.multi().await));
            {
                let failure = redis.transaction(session::mixed()).await.err().expect("queued failure");
                let tx::Error::Queued { index: 1, cause: reply::Failure::Server(bytes) } = &failure else {
                    panic!("wrong queued failure");
                };
                assert_eq!(bytes.as_ref(), b"ERR queued failure");
                assert!(matches!(failure.diagnostic(),
                    tx::Error::Queued { index: 1, cause: reply::Failure::Server(data) }
                        if std::ptr::eq(data, bytes.as_ref())
                ));
            }
            assert!(matches!(redis.transaction(session::mixed()).await,
                Err(tx::Error::Queued { index: 0, cause: reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::Queued, actual: reply::Actual::Ok,
                }) })
            ));
            assert!(matches!(redis.command::<Value, _>(&[b"PING"]).await,
                Ok(Value::Status(bytes)) if bytes.as_ref() == b"QUEUED"));
            assert!(matches!(redis.transaction(session::read(b"a")).await,
                Err(tx::Error::Exec(reply::Failure::Control(cartel_redis::Error::Protocol(
                    protocol::Error::Truncated(protocol::Truncated::Bulk { actual, required })
                )))) if (actual.get(), required.get()) == (9, 13)
            ));
        })).expect("driver")),
    )?.map(drop)
}

#[test]
fn resumes_queued() -> Result<(), ReplyError> {
    use common::{
        Probe as _,
        command::list::{ARRAY, MEMBERS},
    };
    use dope_fiber::task::Task;
    use dope_test::turn;
    use std::pin::pin;

    let config = Prepared::config(Builder::new(Capacities {
        inflight: 3,
        response_bytes: ARRAY.len() + MULTI.1.len(),
        response_frame_bytes: ARRAY.len(),
        response_values: 5,
        response_frame_values: 4,
        ..CAPACITIES
    }))?;
    let list = (MEMBERS, ARRAY);
    AcceptScript::with(
        |peer| {
            peer.accept()?
                .replies(GUARD, &[list, MULTI, TRANSACTION[3], list])
        },
        |server| {
            Prepared::session(config, server, |rt, redis, _| {
                let held = Prepared::ok(
                    turn::TEST
                        .try_run(rt, redis.smembers(b"set"))
                        .expect("array"),
                );
                let conn = turn::TEST
                    .try_run(rt, redis.connection())
                    .expect("drive")
                    .unwrap_or_else(|e| panic!("lease: {:?}", e.diagnostic()));
                let tx = Prepared::ok(turn::TEST.try_run(rt, conn.multi()).expect("MULTI"));
                let mut read = pin!(Task::new(tx.transaction(session::read(b"a"))));
                let guard = turn::Harness::new(Duration::from_millis(20));
                assert!(matches!(
                    rt.drive((), guard.within(read.as_mut())),
                    Ok(Ok(None))
                ));
                drop(held);
                assert!(matches!(turn::TEST.try_run(rt, read), Ok(Ok(None))));
                let next = Prepared::ok(
                    turn::TEST
                        .try_run(rt, redis.smembers(b"set"))
                        .expect("reuse"),
                );
                assert!(next.iter().eq([
                    [b"one".as_slice()],
                    [b"two".as_slice()],
                    [b"three".as_slice()]
                ]));
            })
        },
    )?
    .map(|events| events.assert_empty())
}

#[test]
fn variadic_transactions() -> Result<(), ReplyError> {
    let config = Prepared::config(Prepared::commands(5))?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.replies(GUARD, session::VARIADIC)?;
            socket.write_all(session::VARIADIC_ROWS)?;
            socket.write_all(b":1\r\n")
        },
        |server| {
            Prepared::session(config, server, |rt, redis, _| {
                rt.drive((), dope_fiber::fiber!('_ => async move {
                    let keys = [b"a".as_slice(), b"b".as_slice()];
                    let pairs = [(keys[0], b"x".as_slice()), (keys[1], b"y".as_slice())];
                    redis.wait_active().await.unwrap_or_else(|e| panic!("ready: {:?}", e.diagnostic()));
                    let expected = [Some(b"x".as_slice()), None];
                    let direct = Prepared::ok(redis.mget(&keys).await);
                    assert!(direct.iter().eq(expected));
                    drop(direct);
                    redis.transaction(session::empty()).await
                        .unwrap_or_else(|e| panic!("transaction: {:?}", e.diagnostic()))
                        .expect("empty EXEC").decode();
                    Prepared::ok(redis.mset(&pairs).await);
                    let set = || transaction!(redis, mset(&pairs));
                    assert!(matches!(set().await, Ok(Some(replies)) if replies.decode().0.is_ok()));
                    let fields = Changed {
                        measured: &[[b"q", b"r"]],
                        emitted: &[[b"a", b"x"]],
                    };
                    let replies = redis.transaction(session::variadic(&pairs, &keys, fields)).await
                        .unwrap_or_else(|e| panic!("transaction: {:?}", e.diagnostic()))
                        .expect("EXEC");
                    let (set, get, hash) = replies.decode();
                    assert!(matches!(set, Err(reply::Failure::Server(b"ERR \xff"))));
                    assert_eq!(hash.expect("HSET"), 1);
                    assert!(get.expect("MGET").eq(expected));
                }))
                .expect("driver")
            })
        },
    )?
    .map(drop)
}

#[test]
fn rich_program() -> Result<(), ReplyError> {
    use cartel_redis::{protocol::Line, value::Event};
    let config = Builder::new(Capacities {
        inflight: 10,
        request_frame_bytes: 1024,
        response_frame_bytes: 1024,
        response_bytes: 1024,
        response_values: 64,
        response_frame_values: 64,
        ..CAPACITIES
    });
    let config = Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(GUARD))?;
            let mut buffer = [0; 1024];
            socket.exchange(&mut buffer, MULTI.0, MULTI.1)?;
            let mut received = 0;
            while !buffer[..received].ends_with(b"$4\r\nEXEC\r\n") {
                let n = socket.read(&mut buffer[received..])?;
                assert!(n > 0);
                received += n;
            }
            for _ in 0..9 {
                socket.write_all(b"+QUEUED\r\n")?;
            }
            socket.write_all(
                concat!(
                    "*9\r\n",
                    "+hash\r\n",
                    "*2\r\n*1\r\n-ERR first\r\n*2\r\n:7\r\n-ERR later\r\n",
                    "*2\r\n$1\r\nx\r\n$4\r\n1.25\r\n",
                    "*2\r\n*-1\r\n*2\r\n:3\r\n+4.5\r\n",
                    "*3\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n*2\r\n:1\r\n$1\r\nx\r\n*1\r\n~1\r\n:7\r\n",
                    "|1\r\n+meta\r\n+value\r\n:11\r\n",
                    "*2\r\n$1\r\n9\r\n*1\r\n$1\r\nk\r\n",
                    "*-1\r\n",
                    "*1\r\n*2\r\n:1\r\n-ERR nested\r\n"
                )
                .as_bytes(),
            )
        },
        |server| {
            Prepared::session(config, server, |rt, redis, _| {
                let members = [b"a".as_slice(), b"b".as_slice()];
                let rows = rt
                    .drive(
                        (),
                        transaction!(
                            redis,
                            key_type(b"k"),
                            ping(),
                            zrange_with_scores(b"z", 0, -1),
                            geo_pos(b"map", &members),
                            geo_pos(b"bad", &members),
                            lrange(b"wrong", 0, -1),
                            scan_keys(0, None, None),
                            lrange(b"list", 0, -1),
                            acl_get_user(b"user")
                        ),
                    )
                    .expect("driver")
                    .unwrap_or_else(|e| panic!("transaction: {:?}", e.diagnostic()))
                    .expect("EXEC");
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
                assert!(matches!(
                    bad,
                    Err(reply::Failure::Number(reply::Number::Float {
                        value: b"x",
                        ..
                    }))
                ));
                assert!(matches!(
                    wrong,
                    Err(reply::Failure::Decode(reply::Decode::Expected {
                        expected: reply::Expectation::Array,
                        actual: reply::Actual::Aggregate {
                            line: Line::Attribute,
                            len: 3
                        },
                    }))
                ));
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
            })
        },
    )?
    .map(drop)
}
