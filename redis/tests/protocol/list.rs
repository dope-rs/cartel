use crate::common::{
    command::list::*,
    topology::{Prepared, ReplyError},
};
use cartel_redis::client::ops::{Hashes, Sets};
use cartel_redis::{
    Bytes,
    protocol::parser::{frame::Tail, storage},
    value::{
        list::{bulks, pair},
        reply::{Actual, Decode, Expectation, Failure, Kind},
    },
};
use dope_fiber::session::Drive as _;
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

#[test]
fn owned_rows() {
    use crate::common::command::{restored, scored};
    use cartel_redis::client::GeoCoord;

    let replies: [(&[u8], &[u8]); _] = [
        (
            OPTIONAL.0,
            b"*4\r\n$0\r\n\r\n_\r\n$3\r\none\r\n$3\r\ntwo\r\n",
        ),
        OPTIONAL,
        OPTIONAL,
        (MEMBERS, ARRAY),
        (MEMBERS, b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n$-1\r\n"),
        (OPTIONAL.0, b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n-ERR \xff\r\n"),
        (MEMBERS, b"*-1\r\n"),
        (
            ENTRIES,
            b"*4\r\n$0\r\n\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n",
        ),
        (
            ENTRIES,
            b"*4\r\n$1\r\na\r\n$1\r\n1\r\n-ERR \xff\r\n-ERR later\r\n",
        ),
        (scored::REQUEST, scored::VALID),
        restored::COORDINATES,
        restored::PAGE,
    ];
    Prepared::replies(2, &replies, |runtime, redis| {
        let expected = [Some(b"".as_slice()), None, Some(b"one"), Some(b"two")];
        {
            let [_, key, fields @ ..] = HMGET;
            let mut hmget =
                || Prepared::ok(runtime.drive((), redis.hmget(key, &fields)).expect("HMGET"));
            let values = hmget();
            assert!(matches!(
                values.try_array::<3>(),
                Err(Decode::ArrayLength {
                    expected: 3,
                    actual: 4
                })
            ));
            let actual = match values.try_array::<4>() {
                Ok(array) => array,
                Err(error) => panic!("optional array: {:?}", error.as_ref()),
            };
            assert_eq!(actual, expected);
            let address = actual[3].expect("second value").as_ptr();
            Prepared::members(values.iter(), expected);
            let mut owned = values.try_into_vec().expect("owned members");
            assert!(owned.iter().map(Option::as_deref).eq(expected));
            let last = owned.pop().flatten().expect("second value");
            drop(owned);
            let first = hmget().into_member(2).flatten().expect("selected value");
            assert_eq!(first.as_ref(), b"one");
            assert_eq!((last.as_ref(), last.as_ptr()), (b"two".as_slice(), address));
        }

        {
            let maybe = || redis.command::<Vec<Option<Bytes>>, _>(&HMGET);
            let mut values = Prepared::ok(runtime.drive((), maybe()).expect("raw HMGET"));
            assert!(values.iter().map(Option::as_deref).eq(expected));
            let last = values.pop().flatten().expect("retained value");
            drop(values);
            let strict = || redis.command::<Vec<Bytes>, _>(&[b"SMEMBERS", b"set"]);
            let items = Prepared::ok(runtime.drive((), strict()).expect("raw SMEMBERS"));
            assert!(
                items
                    .iter()
                    .map(AsRef::as_ref)
                    .eq([b"one".as_slice(), b"two", b"three"])
            );
            drop(items);
            assert!(matches!(
                runtime.drive((), strict()),
                Ok(Err(Failure::Decode(Decode::Expected {
                    expected: Expectation::Bulk,
                    actual: Actual::Nil
                })))
            ));
            assert!(
                matches!(runtime.drive((), maybe()), Ok(Err(Failure::Server(b)))
                        if b.as_ref() == b"ERR \xff")
            );
            assert!(
                runtime
                    .drive((), strict())
                    .expect("driver")
                    .is_ok_and(|v| v.is_empty())
            );
            assert_eq!(last.as_ref(), b"two");
        }

        let hash = || redis.command::<Vec<(Bytes, Bytes)>, _>(&[b"HGETALL", b"hash"]);
        let rows = Prepared::ok(runtime.drive((), hash()).expect("HGETALL"));
        assert!(
            rows.iter()
                .map(|(a, b)| (a.as_ref(), b.as_ref()))
                .eq([(b"".as_slice(), b"1".as_slice()), (b"b", b"2"),])
        );
        let kept = rows.into_iter().next().expect("first pair").1;
        let Err(error) = runtime.drive((), hash()).expect("driver") else {
            panic!("late HGETALL error");
        };
        assert_eq!(
            format!("{:?}", error.diagnostic()),
            "Server([69, 82, 82, 32, 255])"
        );
        assert!(matches!(error, Failure::Server(value) if value.as_ref() == b"ERR \xff"));
        let scores = redis.command::<Vec<(Bytes, f64)>, _>(&[
            b"ZREVRANGE",
            b"board",
            b"0",
            b"-1",
            b"WITHSCORES",
        ]);
        assert!(
            matches!(runtime.drive((), scores), Ok(Ok(values)) if values.iter()
            .map(|(b, n)| (b.as_ref(), *n)).eq([(b"alice".as_slice(), 42.5), (b"bob", -7.0)]))
        );
        let coords = redis.command::<Vec<Option<GeoCoord>>, _>(&[b"GEOPOS", b"map", b"a", b"b"]);
        let coords = Prepared::ok(runtime.drive((), coords).expect("GEOPOS"));
        assert_eq!(coords, [Some(GeoCoord::new(1.25, -2.5)), None]);
        let page =
            redis.command::<(u64, Vec<Bytes>), _>(&[b"ZSCAN", b"board", b"17", b"COUNT", b"100"]);
        assert!(
            matches!(runtime.drive((), page), Ok(Ok((23, keys))) if keys.iter()
            .map(AsRef::as_ref).eq([b"a".as_slice(), b"2.5", b"b", b"-1"]))
        );
        assert_eq!(kept.as_ref(), b"1");
    })
    .expect("Redis peer");
}

#[test]
fn array() {
    let replies: [(&[u8], &[u8]); _] = [
        (MEMBERS, ARRAY),
        (
            MEMBERS,
            b"*6\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n$4\r\nfour\r\n$4\r\nfive\r\n$3\r\nsix\r\n",
        ),
        (MEMBERS, b"*0\r\n"),
        (MEMBERS, b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n+last\r\n"),
        (MEMBERS, ARRAY),
        (ENTRIES, REPLIES[0]),
        (ENTRIES, b"*3\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n"),
    ];
    Prepared::replies(1, &replies, |runtime, redis| {
        let mut members = || runtime.drive((), redis.smembers(b"set")).expect("driver");
        {
            let values = Prepared::ok(members());
            assert_eq!(values.len(), 3);
            Prepared::members(values.iter(), [[b"one".as_slice()], [b"two"], [b"three"]]);

            let exact = values.try_exact::<3>().ok().expect("one triple");
            let row = exact.select::<3, 0>();
            let [a, b, c] = row.values();
            assert_eq!(a.len() + b.len() + c.len(), 11);
            let mut row = row.into_inner().select::<1, 1>();
            let [a] = row.values();
            assert_eq!(a, b"one");
            let tail = Tail::from(&mut row);
            let (b, tail) = tail.next();
            let c = tail.last();
            assert_eq!((b, c), (&b"two"[..], &b"three"[..]));
            let address = c.as_ptr();
            let (value, ()) = row.take(()).into_parts();
            assert_eq!(value.as_ref(), b"three");
            assert_eq!(value.as_ref().as_ptr(), address);
        }

        {
            let exact = Prepared::ok(members()).try_exact::<6>();
            let values = exact.ok().expect("six members").into_bulks();
            let rejected = values.try_chunks::<4>().err().expect("incomplete chunk");
            let storage::Length { width, actual } = rejected.error();
            assert_eq!((*width, *actual), (4, 6));
            let (values, _) = rejected.into_parts();
            let rejected = values.try_exact::<2>().err().expect("wrong exact width");
            let (values, _) = rejected.into_parts();
            let chunks = values.try_chunks::<3>().ok().expect("complete triples");
            assert_eq!(chunks.len(), 2);
            let mut place = MaybeUninit::uninit();
            let row = chunks
                .first(&mut place)
                .continue_value()
                .expect("first row");
            assert_eq!(row.values(), [b"one".as_slice(), b"two", b"three"]);
            let row = row.advance().continue_value().expect("second row");
            assert_eq!(row.values(), [b"four".as_slice(), b"five", b"six"]);
            let index = row.index();
            let error = row.fail::<_, Infallible>(bulks::Select::at::<1>(index));
            assert!(matches!(error, pair::VisitError::Value { value, error: 1 }
                                    if value.as_ref() == b"five"));
        }

        {
            let values = Prepared::ok(members());
            let (values, error) = values
                .try_exact::<5>()
                .err()
                .expect("not exact")
                .into_parts();
            assert_eq!((error.width, error.actual), (5, 0));
            let chunks = values.try_chunks::<5>().ok().expect("empty chunks");
            assert!(chunks.is_empty());
            let mut place = MaybeUninit::uninit();
            let owner = chunks.first(&mut place).break_value().expect("empty rows");
            assert!(owner.is_empty());
        }

        assert!(matches!(members(), Err(Failure::Decode(Decode::Expected {
                        expected: Expectation::Bulk, actual: Actual::Status(b)
                    })) if b.as_ref() == b"last"));
        let mut place = MaybeUninit::uninit();
        let mut next = Prepared::ok(members()).first(&mut place);
        while let ControlFlow::Continue(row) = next {
            next = row.advance();
        }
        drop(next);
        let mut pairs = || runtime.drive((), redis.hgetall(b"hash")).expect("driver");
        Prepared::ok(pairs());
        assert!(matches!(
            pairs(),
            Err(Failure::Decode(Decode::ArrayMultiple {
                width: 2,
                actual: 3
            }))
        ));
    })
    .expect("Redis peer");
}

#[test]
fn integer_array() -> Result<(), ReplyError> {
    use crate::common::session::held::Socket as _;
    use dope_test::harness::{GUARD, peer};
    const IDS: &[u8] = b"*1\r\n$3\r\nIDS\r\n";
    let cases = [
        (
            b"*3\r\n:-2\r\n:0\r\n:7\r\n".as_slice(),
            Ok([-2, 0, 7].as_slice()),
        ),
        (b"*-1\r\n", Ok(&[])),
        (b"*2\r\n:2\r\n$1\r\n1\r\n", Err(Kind::Decode)),
        (b"*2\r\n:2\r\n-ERR nested\r\n", Err(Kind::Server)),
    ];
    let config = Prepared::config(Prepared::commands(1))?;
    peer::AcceptScript::with(
        |listener| {
            let mut request = [0; IDS.len()];
            for (wire, _) in &cases {
                let socket = listener.accept_in(Some(GUARD))?;
                socket.exchange(&mut request, IDS, wire)?;
                assert_eq!(socket.read(&mut request[..1])?, 0);
            }
            Ok::<_, peer::Error>(())
        },
        |server| {
            Prepared::session(config, server, |runtime, redis, _| {
                runtime
            .drive((), dope_fiber::fiber!('_ => async move {
                redis.wait_active().await
                    .unwrap_or_else(|e| panic!("Redis ready: {:?}", e.diagnostic()));
                for (_, expected) in cases {
                    let reply = redis.command::<Vec<i64>, _>(&[b"IDS"]).await;
                    let actual = match &reply {
                        Ok(values) => Ok(values.as_slice()),
                        Err(Failure::Decode(Decode::Expected {
                            expected: Expectation::Integer,
                            actual: Actual::Bulk(b),
                        })) if b.as_ref() == b"1" => Err(Kind::Decode),
                        Err(Failure::Server(b)) if b.as_ref() == b"ERR nested" => Err(Kind::Server),
                        Err(error) => panic!("IDS: {:?}", error.diagnostic()),
                    };
                    assert_eq!(actual, expected);
                }
            }))
            .expect("IDS driver");
            })
        },
    )?
    .map(drop)
}
