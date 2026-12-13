use crate::common::{Probe as _, session::held::Socket as _};
use cartel_redis::client::ops::{Hashes, Keys, Sets, Strings};
use cartel_redis::client::settings::Bulk;
use cartel_redis::{Bytes, Error, value::reply};
use dope_fiber::session::Drive as _;
use dope_test::turn;
use o3::buffer::storage::Shared;
use std::{cell::Cell, iter, num::NonZero, time::Duration};

use crate::common::{
    command::{Changed, scripts::*},
    session::held::PING,
    topology::{self, Prepared},
};
use cartel_redis::{
    client::ops::scripts::{self, Invocation},
    request::{self, encode::Length},
};
use dope_test::harness::{GUARD, peer::AcceptScript};

type CommandError<'app, 'd> = reply::Failure<Error<'d>, Bytes<'app, 'd>>;

#[test]
fn request_failure_recycles() -> Result<(), topology::ReplyError> {
    use std::io::Write as _;
    let unread = || iter::from_fn(|| panic!("length iterator advanced after rejection"));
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
    let config = Prepared::config(SINGLE)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.replies(GUARD, RECYCLED)?;
            let mut got = [0; LIMITS.request_frame_bytes];
            let mut expected = Vec::with_capacity(LIMITS.request_frame_bytes);
            for (count, header) in KEY_COUNTS {
                expected.clear();
                expected.extend_from_slice(header);
                for _ in 0..count {
                    expected.extend_from_slice(KEY_BULK);
                }
                expected.extend_from_slice(SPLIT_BULK);
                assert_eq!(
                    Length::wire_len(
                        RETURN_17,
                        count,
                        iter::repeat_n(1, count),
                        1,
                        iter::once(SPLIT[0].len),
                    ),
                    Ok(expected.len())
                );
                socket.exchange(&mut got, &expected, b":17\r\n")?;
            }
            for (len, count) in ARG_LENGTHS.into_iter().zip(iter::repeat(1)).chain([(0, 7)]) {
                expected.clear();
                write!(
                    expected,
                    "*{}\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n",
                    count + 3
                )
                .expect("header");
                for _ in 0..count {
                    write!(expected, "${len}\r\n").expect("length");
                    expected.resize(expected.len() + len, b'x');
                    expected.extend_from_slice(b"\r\n");
                }
                assert_eq!(
                    Length::wire_len(
                        RETURN_17,
                        0,
                        iter::empty(),
                        count,
                        iter::repeat_n(len, count)
                    ),
                    Ok(expected.len())
                );
                socket.exchange(&mut got, &expected, b":17\r\n")?;
            }
            Ok(())
        },
        |server| Prepared::session(config, server, |runtime, redis, _| {
            runtime.drive((), dope_fiber::fiber!('_ => async move {
                redis.wait_active().await
                    .unwrap_or_else(|e| panic!("Redis ready: {:?}", e.diagnostic()));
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
                let encoded = redis.encode::<Result<i64, CommandError<'_, '_>>>(Ok(staged)).await;
                assert!(matches!(Prepared::ok(encoded).await, Err(CommandError::Control(Error::Request(
                    request::Error::Items { declared: 1, actual: 0 }
                )))));
                let one = NonZero::<usize>::MIN;
                for (value, required, room) in [(b"abc".as_slice(), 3, 2), (b"q", 2, 1)] {
                    let changed = Changed { measured: &[[b"x", b""]], emitted: &[[b"x", value]] };
                    let error = redis.hset_iter(b"key", one, changed).await.err().expect("changed length");
                    let CommandError::Control(Error::Request(request::Error::Write(cause))) = error else {
                        panic!("write error: {:?}", error.diagnostic())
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
                assert_eq!(Prepared::ok(hash.await), 1);
                let direct = redis.command::<i64, _>(&[b"HSET", b"key", b"field", b"value"]);
                assert_eq!(Prepared::ok(direct.await), 0);
                let delete = {
                    let keys = [String::from("one"), String::from("two")];
                    redis.del_iter(NonZero::new(keys.len()).expect("two keys"), keys.iter())
                };
                assert_eq!(Prepared::ok(delete.await), 2);
                let add = {
                    let key = String::from("set");
                    let members = [String::from("one"), String::from("two")];
                    redis.sadd_iter(
                        key.as_bytes(), NonZero::new(members.len()).expect("two members"), members.iter()
                    )
                };
                assert_eq!(Prepared::ok(add.await), 2);
                let ack = {
                    let key = String::from("key");
                    let group = String::from("group");
                    let ids = [String::from("1-0"), String::from("2-0")];
                    redis.sequence::<u64, _, 1>(
                        &[b"XACK", key.as_bytes(), group.as_bytes()], ids.len(),
                        ids.iter().map(|id| [id])
                    )
                };
                assert_eq!(Prepared::ok(ack.await), 2);
                let call = (RETURN_17, NO_KEYS, &[b"ok".as_slice()]);
                let empty = Prepared::ok(redis.eval::<Bytes>(&call).await);
                let clone = empty.try_clone().expect("empty clone");
                assert_eq!(Prepared::ok(redis.eval::<i64>(&call).await), 17);
                assert!(empty.is_empty() && clone.is_empty());
                drop((empty, clone));

                let keys = [b"k".as_slice(); 10];
                for (count, header) in KEY_COUNTS {
                    let call = (RETURN_17, &keys[..count], &SPLIT);
                    let expected = header.len() + count * KEY_BULK.len() + SPLIT_BULK.len();
                    assert_eq!(call.wire_len(), Ok(expected));
                    assert_eq!(Prepared::ok(redis.eval::<i64>(&call).await), 17);
                }
                let mut args = [Vec::with_capacity(*ARG_LENGTHS.last().expect("length cases"))];
                for len in ARG_LENGTHS {
                    args[0].resize(len, b'x');
                    let call = (RETURN_17, NO_KEYS, &args);
                    assert_eq!(Prepared::ok(redis.eval::<i64>(&call).await), 17);
                }
                let call = (RETURN_17, NO_KEYS, &[b"".as_slice(); 7]);
                assert_eq!(Prepared::ok(redis.eval::<i64>(&call).await), 17);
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
        let config = Prepared::config(BULK.bulk(Bulk::new(1, capacity)))?;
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
                Prepared::session(config, server, |runtime, redis, _| {
                    assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                    let mut request = redis.eval::<i64>(&call);
                    if capacity == need {
                        use crate::common::session::deadline::Release;
                        for owner in ["command", "reservation"] {
                            let wait = redis.encode(call.prepare());
                            let next = runtime.drive((), Release::new(wait, request)).expect(owner);
                            request = Prepared::ok(next);
                        }
                        assert!(matches!(runtime.drive((), request), Ok(Ok(17))));
                        assert!(matches!(
                            runtime.drive((), redis.eval::<i64>(&call)),
                            Ok(Ok(17))
                        ));
                        assert!(matches!(
                            runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                            Ok(Ok(()))
                        ));
                    } else {
                        let result = runtime.drive((), request).expect("capacity drive");
                        let Err(CommandError::Control(Error::Request(request::Error::Capacity(
                            cause,
                        )))) = result
                        else {
                            panic!("oversized EVAL must fail before submission")
                        };
                        let (actual, cap) = cause.into_parts();
                        assert_eq!((actual.get(), cap), (need, need - 1));
                    }
                })
            },
        )??;
    }
    Ok(())
}

#[test]
fn bulk_retains_reply() -> Result<(), topology::ReplyError> {
    use dope_fiber::task::{Race, Task, time::sleep::Sleep};
    use o3::base::Either;
    use reply::{Actual, Decode, Expectation};
    use std::pin::pin;

    const BODY: usize = 16 * 1024 * 1024 - 64;
    let need = Length::wire_len(RETURN_17, 0, iter::empty(), 1, iter::once(BODY)).expect("EVAL");
    let config = Prepared::config(RETAINED.bulk(Bulk::new(1, need)))?;
    for (complete, first, second) in [
        (true, b"$-1\r\n".as_slice(), b"$0\r\n\r\n".as_slice()),
        (false, b":17\r\n", b"-ERR \xff\r\n"),
    ] {
        let args = [vec![b'x'; BODY]];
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
                let mut left = need;
                let mut bytes = [0; 8192];
                while left != 0 {
                    let count = left.min(bytes.len());
                    peer.read_exact(&mut bytes[..count])?;
                    left -= count;
                }
                peer.wait_closed()
            },
            |server| {
                Prepared::session(config, server, |runtime, redis, timer| {
                    let get = || redis.command::<Option<Shared>, _>(&[b"GET", b"next"]);
                    let held = runtime.drive((), dope_fiber::fiber!('_ => async move {
                        if complete {
                            assert!(Prepared::ok(get().await).is_none());
                            assert!(Prepared::ok(get().await).is_some_and(|b| b.as_ref().is_empty()));
                        } else {
                            assert!(matches!(get().await, Err(CommandError::Decode(Decode::Expected {
                                expected: Expectation::BulkOrNil, actual: Actual::Integer(17),
                            }))));
                            assert!(matches!(get().await, Err(CommandError::Server(bytes)) if bytes.as_ref() == b"ERR \xff"));
                        }
                        Prepared::ok(redis.get(b"held").await).expect("source bytes")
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
                        assert!(turn::TEST.poll_once(pending).await.is_none());
                        Sleep::new(timer, Duration::from_millis(20)).expect("retain blocked reply").await;
                    })).expect("publish GET");
                    let mut send = pin!(Task::new(redis.eval::<i64>(&(RETURN_17, NO_KEYS, &args))));
                    drop(args);
                    let call = (RETURN_17, NO_KEYS, &[&[b'x'; 512][..]]);
                    let mut reserve = pin!(Task::new(
                        redis.encode::<Result<i64, CommandError<'_, '_>>>(call.prepare())
                    ));
                    runtime.drive((), dope_fiber::fiber!('_ => async move {
                        assert!(turn::TEST.poll_once(reserve.as_mut()).await.is_none());
                        let first = Race::new(read.as_mut(), Race::new(send.as_mut(), reserve.as_mut()));
                        let Either::Right(Either::Right(reserved)) = first.await else { panic!("early reply") };
                        drop(Prepared::ok(reserved));
                        assert!(turn::TEST.poll_once(read.as_mut()).await.is_none());
                        assert!(turn::TEST.poll_once(send.as_mut()).await.is_none());
                        assert_eq!(held.as_ref(), &[b'x'; 41]);
                        let owned = match held.try_owned() {
                            Ok(owned) => owned,
                            Err(bytes) => panic!("unique transfer: {:?}", bytes.as_ref()),
                        };
                        assert_eq!(owned.as_ref().as_ptr(), pointer);
                        let next = Prepared::ok(read.as_mut().await).expect("next bytes");
                        assert_eq!(next.as_ref(), &[b'y'; 25]);
                        let Err(error) = send.as_mut().await else { panic!("old suffix rejected") };
                        assert!(matches!(&error, CommandError::Control(Error::ResponseFront(
                            cartel_core::reply::order::Front::Empty)) if complete)
                            || matches!(&error, CommandError::Control(Error::UnexpectedResponse) if !complete),
                            "{:?}", error.diagnostic());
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
    use dope_fiber::task::Task;
    use std::pin::pin;

    const REQUEST: &[u8] = b"*2\r\n$4\r\nINCR\r\n$3\r\nkey\r\n";
    let config = Prepared::config(Prepared::commands(3))?;
    AcceptScript::with(
        |listener| {
            let peer = listener.accept()?;
            peer.replies(
                GUARD,
                &[
                    (REQUEST, b""),
                    (REQUEST, b":1\r\n:2"),
                    (REQUEST, b"\r\n:3\r\n:4\r\n"),
                ],
            )?;
            peer.wait_closed()
        },
        |server| {
            Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let call = || redis.command::<i64, _>(&[b"INCR", b"key"]);
                let mut first = pin!(Task::new(call()));
                let mut second = pin!(Task::new(call()));
                for task in [first.as_mut(), second.as_mut()] {
                    assert!(
                        runtime
                            .drive((), turn::TEST.poll_once(task))
                            .expect("publish INCR")
                            .is_none()
                    );
                }
                assert!(matches!(runtime.drive((), first.as_mut()), Ok(Ok(1))));
                let mut third = pin!(Task::new(call()));
                assert!(
                    runtime
                        .drive((), turn::TEST.poll_once(third.as_mut()))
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
