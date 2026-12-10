use crate::common::session::held::Socket as _;
use cartel_redis::client::settings::Bulk;
use cartel_redis::protocol::parser::frame::Reply;
use cartel_redis::{Bytes, Error, Value, value::reply};
use dope_test::{alloc::Tracker, fibers};
use o3::buffer::storage::Shared;
use std::{cell::Cell, iter, num::NonZero, time::Duration};

use cartel_redis::{
    client::{
        GeoCoord,
        ops::scripts::{self, Invocation},
    },
    request::{self, encode::Length},
    value,
};
use common::{
    command::{Changed, scripts::*},
    session::held::PING,
    topology,
};
use dope_test::harness::{GUARD, peer::AcceptScript};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

type CommandError<'app, 'd> = reply::Failure<Error<'d>, Bytes<'app, 'd>>;

#[test]
fn eval_owned() {
    use reply::{Actual, Decode, Expectation};
    let mut escaped = None;
    topology::Prepared::replies(2, EVAL_OWNED, |runtime, redis| {
        let result = runtime.drive((), dope_fiber::fiber!('_ => async move {
            let keys = vec![b"event:42".to_vec(), vec![0, 1, 2]];
            let args = vec![b"first".to_vec(), b"second".to_vec()];
            let call = (RETURN_17, &keys, &args);
            let raw = || redis.eval::<Reply>(&call);
            let pair = || redis.eval::<(Bytes, Bytes)>(&call);
            let coords = || redis.eval::<GeoCoord>(&call);
            let mut conn = redis.connection().await.expect("leased connection");
            let rows = [
                Segmented { len: 8, chunks: [b"event:".as_slice(), b"42"] },
                Segmented { len: 3, chunks: [b"\0".as_slice(), b"\x01\x02"] },
            ];
            let items = Cell::new(rows.as_slice());
            let split = scripts::Prepared::try_new(RETURN_17, Rows { count: 2, items: &items }, args.as_slice())
                .expect("segmented keys");
            let prepared = call.prepare().expect("prepared EVAL");
            assert_eq!(conn.eval::<i64>(&split).await.expect("integer"), 17);
            let reply = conn.eval::<Reply>(&prepared).await.expect("custom decoder retained the error");
            drop(conn);
            assert!(matches!(reply.value(),
                value::Event::Error(bytes) if bytes.as_ref() == b"ERR retained"));
            assert!(matches!(reply.decode::<Value>(),
                Err(CommandError::Server(cause)) if cause.as_ref() == b"ERR retained"));
            let (first, second) = pair().await.expect("two retained bulk owners");
            assert_eq!(coords().await.expect("position"), GeoCoord::new(1.25, -2.0));
            assert!(matches!(pair().await, Err(CommandError::Decode(Decode::Expected {
                expected: Expectation::Bulk, actual: Actual::Array { len: 3 },
            }))));
            assert_eq!(first.as_ref(), b"first");
            drop(first);
            assert!(matches!(coords().await, Err(CommandError::Decode(Decode::Expected {
                expected: Expectation::Float, actual: Actual::Array { len: 3 },
            }))));
            assert_eq!(second.as_ref(), b"second");
            drop(second);
            let empty = b"".as_slice();
            for (left, right) in [(empty, b"r".as_slice()), (b"l", empty), (empty, empty)] {
                let (a, b) = pair().await.expect("empty bulks");
                assert_eq!((a.as_ref(), b.as_ref()), (left, right));
            }
            let reply = raw().await.expect("admitted tree");
            assert!(matches!(Tracker::fail_after(1, || reply.decode::<Value>()),
                Err(CommandError::Control(Error::Allocation(o3::alloc::Error::Exhausted)))));
            let value = redis.acquire().await.expect("frame").eval::<Value>(&prepared)
                .await.expect("owned tree");
            let info = redis.info_owned(b"server").await.expect("independent INFO");
            (value, info)
        }));
        escaped = Some(result.expect("EVAL driver"));
    })
    .expect("EVAL peer");
    let (value, info) = escaped.expect("results");
    assert_eq!(info.as_ref(), b"6.2");
    let values = value.decode::<Vec<Value>>().expect("root array");
    let [
        binary,
        Value::Array(array),
        Value::Integer(17),
        Value::Array(empty),
    ]: [Value; 4] = values.try_into().expect("four children")
    else {
        panic!("root fields")
    };
    let binary = binary.decode::<Shared>().expect("bulk");
    assert_eq!(binary.as_ref(), b"\0\xff");
    assert!(empty.is_empty());
    let [error, status @ Value::Status(_), nil @ Value::Nil]: [Value; 3] =
        array.try_into().expect("three children")
    else {
        panic!("nested fields")
    };
    let Err(reply::Failure::Server(bytes)) = error.decode::<i64>() else {
        panic!("server")
    };
    let pair = Value::Array(vec![Value::Nil, Value::Error(bytes)]);
    assert!(matches!(pair.decode::<(Shared, Shared)>(),
        Err(reply::Failure::Server(bytes)) if bytes.as_ref() == b"ERR \xff"));
    assert!(
        matches!(status.decode::<u64>(), Err(reply::Failure::Number(reply::Number::Integer {
        value, cause: reply::Invalid::Byte { offset: 0, actual: b'c' },
    })) if value.as_ref() == b"cached")
    );
    let short = Value::Array(vec![Value::Integer(1)]);
    assert!(matches!(
        short.decode::<GeoCoord>(),
        Err(reply::Failure::Decode(Decode::ArrayLength {
            expected: 2,
            actual: 1
        }))
    ));
    let points = Value::Set(vec![
        Value::Array(vec![Value::Bulk(info), Value::Integer(-2)]),
        nil,
    ]);
    let Err(reply::Failure::Control(rejected)) =
        Tracker::fail_after(0, || points.decode::<Vec<Option<GeoCoord>>>())
    else {
        panic!("coordinate allocation")
    };
    let (points, cause) = rejected.into_parts();
    assert!(matches!(cause, o3::alloc::Error::Exhausted));
    assert!(matches!(points, Value::Set(_)));
    let points = points
        .decode::<Vec<Option<GeoCoord>>>()
        .expect("coordinates");
    assert_eq!(points, [Some(GeoCoord::new(6.2, -2.0)), None]);
}

#[test]
fn request_failure_recycles() -> Result<(), topology::ReplyError> {
    let polled = Cell::new(false);
    let unread = || {
        iter::from_fn(|| {
            polled.set(true);
            None
        })
    };
    for (keys, args, expected) in PREFIX_ERRORS {
        assert_eq!(
            Length::wire_len(b"", keys, unread(), args, unread()),
            Err(expected)
        );
    }
    for (count, lengths, expected) in KEY_LENGTH_ERRORS {
        assert_eq!(
            Length::wire_len(b"", count, lengths.iter().copied(), 1, unread()),
            Err(expected)
        );
    }
    assert!(!polled.get(), "length iterator advanced after rejection");
    let config = topology::Prepared::config(SINGLE)?;
    AcceptScript::with(
        |peer| peer.accept()?.replies(GUARD, RECYCLED),
        |server| topology::Prepared::session(config, server, |runtime, redis, _| {
            runtime.drive((), dope_fiber::fiber!('_ => async move {
                redis.wait_active().await.expect("Redis ready");
                let invalid = [Segmented { len: 1, chunks: [b"xx".as_slice()] }];
                let error = redis.eval::<i64>(&(RETURN_17, NO_KEYS, &invalid)).await
                    .err().expect("invalid bulk before submission");
                assert!(matches!(error, CommandError::Control(Error::Request(
                    request::Error::BulkLength { declared: 1, actual: 2 }
                ))));
                let keys = [b"x".as_slice()];
                let items = Cell::new(keys.as_slice());
                let staged = scripts::Prepared::try_new(RETURN_17, Rows { count: 1, items: &items }, NO_KEYS)
                    .expect("one key");
                items.set(NO_KEYS);
                let error = redis.encode::<Result<i64, CommandError<'_, '_>>>(Ok(staged))
                    .await.expect("encode").await;
                assert!(matches!(error, Err(CommandError::Control(Error::Request(
                    request::Error::Items { declared: 1, actual: 0 }
                )))));
                let one = NonZero::<usize>::MIN;
                for (value, required, room) in [(b"abc".as_slice(), 3, 2), (b"q", 2, 1)] {
                    let changed = Changed { measured: &[[b"x", b""]], emitted: &[[b"x", value]] };
                    let error = redis.hset_iter(b"key", one, changed).await.err().expect("changed length");
                    let CommandError::Control(Error::Request(request::Error::Write(cause))) = error else {
                        panic!("write error: {error:?}")
                    };
                    let (need, remaining) = cause.into_parts();
                    assert_eq!((need.get(), remaining), (required, room));
                }
                let fields = [[b"a".as_slice(), b"b".as_slice()]];
                let too_few = redis.hset_iter(b"key", NonZero::new(2).expect("two"), fields.into_iter());
                assert!(matches!(too_few.await, Err(CommandError::Control(Error::Request(
                    request::Error::Items { declared: 2, actual: 1 }
                )))));
                let changed = Changed {
                    measured: &[[b"abcdefgh", b"abcdefgh"]],
                    emitted: &[[b"a", b"b"], [b"a", b"b"]],
                };
                let too_many = redis.hset_iter(b"key", one, changed);
                assert!(matches!(too_many.await, Err(CommandError::Control(Error::Request(
                    request::Error::Items { declared: 1, actual: 2 }
                )))));
                let hash = {
                    let field = String::from("field");
                    let value = String::from("value");
                    redis.hset_iter(b"key", one, [(field.as_str(), value.as_bytes())].into_iter())
                };
                assert_eq!(hash.await.expect("HSET"), 1);
                let direct = redis.command::<i64, _>(&[b"HSET", b"key", b"field", b"value"]);
                assert_eq!(direct.await.expect("raw HSET"), 0);
                let delete = {
                    let keys = [String::from("one"), String::from("two")];
                    redis.del_iter(NonZero::new(keys.len()).expect("two keys"), keys.iter())
                };
                assert_eq!(delete.await.expect("DEL"), 2);
                let add = {
                    let key = String::from("set");
                    let members = [String::from("one"), String::from("two")];
                    redis.sadd_iter(
                        key.as_bytes(), NonZero::new(members.len()).expect("two members"), members.iter()
                    )
                };
                assert_eq!(add.await.expect("SADD"), 2);
                let ack = {
                    let key = String::from("key");
                    let group = String::from("group");
                    let ids = [String::from("1-0"), String::from("2-0")];
                    redis.sequence::<u64, _, 1>(
                        &[b"XACK", key.as_bytes(), group.as_bytes()], ids.len(),
                        ids.iter().map(|id| [id])
                    )
                };
                assert_eq!(ack.await.expect("XACK"), 2);
                let call = (RETURN_17, NO_KEYS, &[b"ok".as_slice()]);
                let empty = redis.eval::<Bytes>(&call).await.expect("empty bulk");
                let clone = empty.try_clone().expect("empty clone");
                assert_eq!(redis.eval::<i64>(&call).await.expect("integer"), 17);
                assert!(empty.is_empty() && clone.is_empty());
            })).expect("command driver");
        }),
    )?.map(drop)
}

#[test]
fn bulk_boundary() -> Result<(), topology::ReplyError> {
    const ARGUMENT_BYTES: usize = 300 * 1024;
    const HEADER: &[u8] = b"*4\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n$307200\r\n";
    let args = [vec![b'x'; ARGUMENT_BYTES]];
    let call = (RETURN_17, NO_KEYS, &args);
    let need = call.wire_len().expect("test operation must succeed");
    assert!(need > 256 * 1024);

    for capacity in [need, need - 1] {
        let config = topology::Prepared::config(BULK.bulk(Bulk::new(1, capacity)))?;
        AcceptScript::with(
            move |peer| {
                let socket = peer.accept()?;
                if capacity == need {
                    let mut got = vec![0_u8; need];
                    for _ in 0..2 {
                        socket.read_exact(&mut got)?;
                        let arg = got
                            .strip_prefix(HEADER)
                            .and_then(|rest| rest.strip_suffix(b"\r\n"))
                            .expect("bulk EVAL framing");
                        assert_eq!(arg.len(), ARGUMENT_BYTES);
                        assert!(arg.iter().all(|&byte| byte == b'x'));
                        socket.write_all(b":17\r\n")?;
                    }
                    socket.exchange(&mut got, PING, b"+PONG\r\n")
                } else {
                    let mut byte = [0_u8; 1];
                    assert_eq!(socket.read(&mut byte)?, 0);
                    Ok(())
                }
            },
            |server| {
                topology::Prepared::session(config, server, |runtime, redis, _| {
                    assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                    let request = if capacity == need {
                        use common::session::deadline::Release;
                        let held = redis.eval::<i64>(&call);
                        let wait =
                            || redis.encode::<Result<i64, CommandError<'_, '_>>>(call.prepare());
                        let reserved = runtime
                            .drive((), Release::new(wait(), held))
                            .expect("reservation drive")
                            .expect("command return wakes reservation");
                        runtime
                            .drive((), Release::new(wait(), reserved))
                            .expect("reservation drive")
                            .expect("reservation return wakes reservation")
                    } else {
                        redis.eval::<i64>(&call)
                    };
                    let result = runtime.drive((), request);
                    if capacity == need {
                        assert!(matches!(result, Ok(Ok(17))));
                        assert!(matches!(
                            runtime.drive((), redis.eval::<i64>(&call)),
                            Ok(Ok(17))
                        ));
                        assert!(matches!(
                            runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                            Ok(Ok(()))
                        ));
                    } else {
                        assert!(
                            matches!(
                                result,
                                Ok(Err(CommandError::Control(
                                    Error::Request(
                                        request::Error::Capacity(cause)
                                    )
                                ))) if {
                                    let (actual, cap) = cause.into_parts();
                                    actual.get() == need && cap == need - 1
                                }
                            ),
                            "oversized EVAL must fail before submission"
                        );
                    }
                })
            },
        )??;
    }
    Ok(())
}

#[test]
fn bulk_retains_reply() -> Result<(), topology::ReplyError> {
    use dope::core::executor::task::{Race, Task, time::sleep::Sleep};
    use o3::base::Either;
    use reply::{Actual, Decode, Expectation};
    use std::pin::pin;

    for (complete, first, second) in [
        (true, b"$-1\r\n".as_slice(), b"$0\r\n\r\n".as_slice()),
        (false, b":17\r\n", b"-ERR \xff\r\n"),
    ] {
        let args = [vec![b'x'; 16 * 1024 * 1024 - 64]];
        let need = (RETURN_17, NO_KEYS, &args)
            .prepare()
            .expect("EVAL")
            .wire_len();
        let config = topology::Prepared::config(RETAINED.bulk(Bulk::new(1, need.get())))?;
        AcceptScript::with(
            move |listener| {
                let peer = listener.accept()?;
                const NEXT: &[u8] = b"*2\r\n$3\r\nGET\r\n$4\r\nnext\r\n";
                const HELD: &[u8] = b"*2\r\n$3\r\nGET\r\n$4\r\nheld\r\n";
                peer.replies(GUARD, &[(NEXT, first), (NEXT, second), (HELD, b"$41\r\n")])?;
                peer.write_all(&[b'x'; 41])?;
                peer.write_all(b"\r\n")?;
                const REPLY: &[u8] = b"$25\r\nyyyyyyyyyyyyyyyyyyyyyyyyy\r\n:7\r\n";
                let suffix = if complete {
                    REPLY
                } else {
                    &REPLY[..REPLY.len() - 2]
                };
                peer.exchange(&mut [0; NEXT.len()], NEXT, suffix)?;
                let mut left = need.get();
                let mut bytes = [0; 8192];
                while left != 0 {
                    let count = left.min(bytes.len());
                    peer.read_exact(&mut bytes[..count])?;
                    left -= count;
                }
                peer.wait_closed()
            },
            |server| {
                topology::Prepared::session(config, server, |runtime, redis, timer| {
                    let get = || redis.cmd::<Option<Shared>>(&[b"GET", b"next"]);
                    let held = runtime.drive((), dope_fiber::fiber!('_ => async move {
                        if complete {
                            assert!(get().await.expect("nil").is_none());
                            assert!(get().await.expect("empty bulk").is_some_and(|b| b.as_ref().is_empty()));
                        } else {
                            assert!(matches!(get().await, Err(CommandError::Decode(Decode::Expected {
                                expected: Expectation::BulkOrNil, actual: Actual::Integer(17),
                            }))));
                            assert!(matches!(get().await, Err(CommandError::Server(bytes)) if bytes.as_ref() == b"ERR \xff"));
                        }
                        redis.get(b"held").await.expect("source reply").expect("source bytes")
                    })).expect("source drive");
                    let pointer = held.as_ptr();
                    let alias = held.try_clone().expect("shared source");
                    let Err(held) = held.try_owned() else {
                        panic!("shared rejection")
                    };
                    drop(alias);
                    let mut read = pin!(Task::new(get()));
                    let pending = read.as_mut();
                    runtime.drive((), dope_fiber::fiber!('_ => async move {
                        assert!(fibers::TEST.poll_once(pending).await.is_none());
                        Sleep::new(timer, Duration::from_millis(20)).expect("retain blocked reply").await;
                    })).expect("publish GET");
                    let mut send = pin!(Task::new(redis.eval::<i64>(&(RETURN_17, NO_KEYS, &args))));
                    drop(args);
                    let call = (RETURN_17, NO_KEYS, &[&[b'x'; 512][..]]);
                    let mut reserve = pin!(Task::new(
                        redis.encode::<Result<i64, CommandError<'_, '_>>>(call.prepare())
                    ));
                    runtime.drive((), dope_fiber::fiber!('_ => async move {
                        assert!(fibers::TEST.poll_once(reserve.as_mut()).await.is_none());
                        let first = Race::new(read.as_mut(), Race::new(send.as_mut(), reserve.as_mut()));
                        let Either::Right(Either::Right(reserved)) = first.await else { panic!("early reply") };
                        drop(reserved.expect("send returns bulk frame"));
                        assert!(fibers::TEST.poll_once(read.as_mut()).await.is_none());
                        assert!(fibers::TEST.poll_once(send.as_mut()).await.is_none());
                        assert_eq!(held.as_ref(), &[b'x'; 41]);
                        let owned = held.try_owned().expect("unique transfer");
                        assert_eq!(owned.as_ref().as_ptr(), pointer);
                        let next = read.as_mut().await.expect("released credit").expect("next bytes");
                        assert_eq!(next.as_ref(), &[b'y'; 25]);
                        let Err(error) = send.as_mut().await else { panic!("old suffix rejected") };
                        assert!(matches!(&error, CommandError::Control(Error::ResponseFront(
                            cartel_core::reply::order::Front::Empty)) if complete)
                            || matches!(&error, CommandError::Control(Error::UnexpectedResponse) if !complete),
                            "{error:?}");
                        assert_eq!(owned.as_ref(), &[b'x'; 41]);
                    })).expect("retained replies");
                })
            },
        )??;
    }
    Ok(())
}

#[test]
fn keeps_published_cohort() -> Result<(), topology::ReplyError> {
    use dope::core::executor::task::Task;
    use std::pin::pin;

    const REQUEST: &[u8] = b"*2\r\n$4\r\nINCR\r\n$3\r\nkey\r\n";
    let config = topology::Prepared::config(topology::Prepared::commands(3))?;
    AcceptScript::with(
        |listener| {
            let peer = listener.accept()?;
            peer.read_wait(Some(GUARD))?;
            let mut request = [0; REQUEST.len()];
            for _ in 0..2 {
                peer.read_exact(&mut request)?;
                assert_eq!(request, REQUEST);
            }
            peer.write_all(b":1\r\n:2")?;
            peer.exchange(&mut request, REQUEST, b"\r\n:3\r\n:4\r\n")?;
            peer.wait_closed()
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let call = || redis.command::<i64, _>(&[b"INCR", b"key"]);
                let mut first = pin!(Task::new(call()));
                let mut second = pin!(Task::new(call()));
                for task in [first.as_mut(), second.as_mut()] {
                    assert!(
                        runtime
                            .drive((), fibers::TEST.poll_once(task))
                            .expect("publish INCR")
                            .is_none()
                    );
                }
                assert!(matches!(runtime.drive((), first.as_mut()), Ok(Ok(1))));
                let mut third = pin!(Task::new(call()));
                assert!(
                    runtime
                        .drive((), fibers::TEST.poll_once(third.as_mut()))
                        .expect("publish later INCR")
                        .is_none()
                );
                assert!(matches!(runtime.drive((), second.as_mut()), Ok(Ok(2))));
                assert!(matches!(runtime.drive((), third.as_mut()), Ok(Ok(3))));
                assert!(matches!(
                    runtime.drive((), call()),
                    Ok(Err(CommandError::Control(Error::ResponseFront(
                        cartel_core::reply::order::Front::Empty
                    ))))
                ));
            })
        },
    )?
    .map(drop)
}

#[test]
fn split_is_one_bulk() -> Result<(), topology::ReplyError> {
    use std::io::Write as _;
    let config = topology::Prepared::config(SINGLE)?;
    AcceptScript::with(
        |listener| {
            let socket = listener.accept()?;
            let mut got = [0; LIMITS.request_frame_bytes];
            for (count, header) in KEY_COUNTS {
                let got = &mut got[..header.len() + count * KEY_BULK.len() + SPLIT_BULK.len()];
                assert_eq!(
                    Length::wire_len(
                        RETURN_17,
                        count,
                        iter::repeat_n(1, count),
                        1,
                        iter::once(SPLIT[0].len),
                    ),
                    Ok(got.len())
                );
                socket.read_exact(got)?;
                let (actual, rest) = got.split_at(header.len());
                assert_eq!(actual, header);
                let (keys, argument) = rest.split_at(count * KEY_BULK.len());
                assert!(
                    keys.as_chunks::<{ KEY_BULK.len() }>()
                        .0
                        .iter()
                        .all(|key| key == KEY_BULK)
                );
                assert_eq!(argument, SPLIT_BULK);
                socket.write_all(b":17\r\n")?;
            }
            let mut expected = Vec::with_capacity(LIMITS.request_frame_bytes);
            for len in ARG_LENGTHS {
                expected.clear();
                write!(
                    expected,
                    "*4\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n${len}\r\n"
                )
                .expect("header");
                expected.resize(expected.len() + len, b'x');
                expected.extend_from_slice(b"\r\n");
                assert_eq!(
                    Length::wire_len(RETURN_17, 0, iter::empty(), 1, iter::once(len)),
                    Ok(expected.len())
                );
                socket.exchange(&mut got, &expected, b":17\r\n")?;
            }
            expected.clear();
            expected.extend_from_slice(b"*10\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n");
            for _ in 0..7 {
                expected.extend_from_slice(b"$0\r\n\r\n");
            }
            assert_eq!(
                Length::wire_len(RETURN_17, 0, iter::empty(), 7, iter::repeat_n(0, 7)),
                Ok(expected.len())
            );
            socket.exchange(&mut got, &expected, b":17\r\n")
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                runtime
                .drive((), dope_fiber::fiber!('_ => async move {
                    redis.wait_active().await.expect("Redis ready");
                    let keys = [b"k".as_slice(); 10];
                    for (count, header) in KEY_COUNTS {
                        let call = (RETURN_17, &keys[..count], &SPLIT);
                        let expected = header.len() + count * KEY_BULK.len() + SPLIT_BULK.len();
                        assert_eq!(call.wire_len(), Ok(expected));
                        assert_eq!(redis.eval::<i64>(&call).await.expect("split EVAL"), 17);
                    }
                    let mut args = [Vec::with_capacity(*ARG_LENGTHS.last().expect("length cases"))];
                    for len in ARG_LENGTHS {
                        args[0].resize(len, b'x');
                        let call = (RETURN_17, NO_KEYS, &args);
                        assert_eq!(redis.eval::<i64>(&call).await.expect("bulk EVAL"), 17);
                    }
                    let call = (RETURN_17, NO_KEYS, &[b"".as_slice(); 7]);
                    assert_eq!(redis.eval::<i64>(&call).await.expect("empty arguments"), 17);
                }))
                .expect("EVAL driver");
            })
        },
    )?
    .map(drop)
}
