use cartel_redis::client::settings::{Builder, Bulk, Capacities};
use cartel_redis::{Value, client::conn::tx, transaction, value::reply};
use common::{
    command::Changed,
    session::{
        self, CAPACITIES, MULTI, TRANSACTION,
        held::{self, Socket as _},
    },
    topology::{Prepared, ReplyError},
};
use dope_test::harness::{GUARD, peer::AcceptScript};
use std::{num::NonZero, time::Duration};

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
            let replies = redis.transaction(session::mixed())
                .await.expect("transaction").expect("committed transaction");
            let (first, second, length, last) = replies.decode();
            assert_eq!(first.expect("GET"), Some(b"x".as_slice()));
            assert!(matches!(second, Err(reply::Failure::Server(b"WRONGTYPE integer"))));
            assert!(matches!(length, Err(reply::Failure::Decode(reply::Decode::NegativeInteger(-2)))));
            assert_eq!(last.expect("missing"), None);
            drop(replies);

            assert!(matches!(redis.transaction(session::read(b"a")).await, Ok(None)));
            let conn = redis.connection().await.expect("lease");
            let tx = conn.multi().await.expect("MULTI");
            tx.discard().await.expect("DISCARD");
            assert!(matches!(
                redis.transaction(session::read(b"a")).await,
                Err(tx::Error::Begin(reply::Failure::Server(error))) if error.as_ref() == b"NOPERM MULTI"
            ));
            redis.ping().await.expect("reused after MULTI rejection");
        })).expect("driver")),
    )?.map(drop)
}

#[test]
fn closes_dirty_leases() -> Result<(), ReplyError<held::Error>> {
    let config = Prepared::config(Prepared::commands(6))?;
    AcceptScript::with(
        |peer| {
            for response in [
                None,
                Some(b"+QUEUED\r\n-ERR queued failure\r\n+QUEUED\r\n+QUEUED\r\n-EXECABORT rejected\r\n".as_slice()),
                Some(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*-1\r\n".as_slice()),
            ] {
                let socket = peer.accept_in(Some(GUARD))?;
                socket.read_wait(Some(GUARD))?;
                let mut request = [0; 128];
                socket.exchange(&mut request, MULTI.0, MULTI.1)?;
                if let Some(response) = response {
                    socket.exchange(&mut request, TRANSACTION[1].0, response)?;
                }
                assert_eq!(socket.read(&mut request[..1])?, 0);
            }
            peer.accept_in(Some(GUARD))?
                .replies(GUARD, &[(held::PING, b"+QUEUED\r\n")])
                .map_err(Into::into)
        },
        |server| Prepared::session(config, server, |rt, redis, _| rt.drive((), dope_fiber::fiber!('_ => async move {
            let conn = redis.connection().await.expect("lease");
            let tx = conn.multi().await.expect("MULTI");
            drop(tx);
            let queued = redis.transaction(session::mixed()).await;
            assert!(matches!(queued, Err(tx::Error::Queued { index: 1, cause: reply::Failure::Server(error) })
                if error.as_ref() == b"ERR queued failure"));
            assert!(matches!(redis.transaction(session::mixed()).await,
                Err(tx::Error::Queued { index: 0, cause: reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::Queued, actual: reply::Actual::Ok,
                }) })
            ));
            assert!(matches!(redis.command::<Value, _>(&[b"PING"]).await,
                Ok(Value::Status(bytes)) if bytes.as_ref() == b"QUEUED"));
        })).expect("driver")),
    )?.map(drop)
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
                    redis.wait_active().await.expect("ready");
                    let direct = redis.mget(&keys).await.expect("MGET");
                    assert!(direct.iter().eq([Some(b"x".as_slice()), None]));
                    drop(direct);
                    redis.mset(&pairs).await.expect("MSET");
                    let set = || transaction!(redis, mset(&pairs));
                    assert!(matches!(set().await, Ok(Some(replies)) if replies.decode().0.is_ok()));
                    let fields = Changed {
                        measured: &[[b"q", b"r"]],
                        emitted: &[[b"a", b"x"]],
                    };
                    let replies = redis.transaction(session::variadic(&pairs, &keys, fields))
                        .await.expect("transaction").expect("EXEC");
                    let (set, get, hash) = replies.decode();
                    assert!(matches!(set, Err(reply::Failure::Server(b"ERR \xff"))));
                    assert_eq!(hash.expect("HSET"), 1);
                    assert!(get.expect("MGET").eq([Some(b"x".as_slice()), None]));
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
                    .expect("transaction")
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
