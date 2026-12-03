use cartel_redis::protocol::parser::{
    frame::{Groups, Maybe, Tail},
    storage,
};
use std::convert::Infallible;
use std::{mem::MaybeUninit, time::Duration};

use cartel_redis::{
    value,
    value::{
        list::{bulks, pair},
        reply,
    },
};
use common::{command::list::*, topology};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn array() {
    let replies: [(&[u8], &[u8]); 6] = [
        (
            b"*4\r\n$5\r\nHMGET\r\n$4\r\nhash\r\n$1\r\na\r\n$1\r\nb\r\n",
            b"*2\r\n$0\r\n\r\n$-1\r\n",
        ),
        (MEMBERS, ARRAY),
        (
            MEMBERS,
            b"*6\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n$4\r\nfour\r\n$4\r\nfive\r\n$3\r\nsix\r\n",
        ),
        (MEMBERS, b"*0\r\n"),
        (MEMBERS, b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n+last\r\n"),
        (ENTRIES, b"*3\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n"),
    ];
    TcpScript::with(
        move |socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            for (request, reply) in replies {
                let mut received = vec![0_u8; request.len()];
                socket.read_exact(&mut received).expect("Redis request");
                assert_eq!(received, request);
                socket.write_all(reply).expect("Redis response");
            }
        },
        |server| {
            let reports = topology::Prepared::try_from((
                try_config(1).expect("list configuration"),
                server.addr(),
            ))
            .expect("Redis topology")
            .run(
                |runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));

                    {
                        let fields = [b"a".as_slice(), b"b".as_slice()];
                        let values = runtime
                            .drive(redis.slices::<Groups<'_, '_, '_, 1, Maybe>, _>(
                                &[b"HMGET", b"hash"],
                                fields,
                            ))
                            .expect("optional operation")
                            .ok()
                            .expect("optional reply");
                        assert!(matches!(
                            values.try_array::<3>(),
                            Err(reply::Decode::ArrayLength {
                                expected: 3,
                                actual: 2
                            })
                        ));
                        let expected = [Some(b"".as_slice()), None];
                        assert_eq!(
                            values.try_array::<2>().ok().expect("optional pair"),
                            expected
                        );
                        let mut iter = values.iter();
                        for (index, value) in expected.into_iter().enumerate() {
                            let left = expected.len() - index;
                            assert_eq!(iter.len(), left);
                            assert_eq!(iter.size_hint(), (left, Some(left)));
                            assert_eq!(iter.next(), Some(value));
                        }
                        assert_eq!(iter.len(), 0);
                        assert_eq!(iter.size_hint(), (0, Some(0)));
                        assert_eq!(iter.next(), None);
                    }

                    {
                        let values = runtime
                            .drive(
                                redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                            )
                            .expect("array operation")
                            .ok()
                            .expect("array reply");
                        assert_eq!(values.len(), 3);
                        let mut iter = values.iter();
                        assert_eq!(iter.size_hint(), (3, Some(3)));
                        assert_eq!(iter.next(), Some([&b"one"[..]]));
                        assert_eq!(iter.next(), Some([&b"two"[..]]));
                        assert_eq!(iter.next(), Some([&b"three"[..]]));
                        assert_eq!(iter.size_hint(), (0, Some(0)));
                        assert_eq!(iter.next(), None);
                        assert_eq!(iter.next(), None);
                        drop(iter);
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
                        let values = runtime
                            .drive(
                                redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                            )
                            .expect("chunk operation")
                            .ok()
                            .expect("chunk reply");
                        let rejected = values.try_chunks::<4>().err().expect("incomplete chunk");
                        assert!(matches!(
                            rejected.error(),
                            storage::Length {
                                width: 4,
                                actual: 6
                            }
                        ));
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
                        let values = runtime
                            .drive(
                                redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                            )
                            .expect("empty operation")
                            .ok()
                            .expect("empty reply");
                        let (values, error) = values
                            .try_exact::<5>()
                            .err()
                            .expect("not exact")
                            .into_parts();
                        assert!(matches!(
                            error,
                            storage::Length {
                                width: 5,
                                actual: 0
                            }
                        ));
                        let chunks = values.try_chunks::<5>().ok().expect("empty chunks");
                        assert!(chunks.is_empty());
                        let mut place = MaybeUninit::uninit();
                        let owner = chunks.first(&mut place).break_value().expect("empty rows");
                        assert!(owner.is_empty());
                    }

                    {
                        let error = runtime
                            .drive(
                                redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                            )
                            .expect("late operation")
                            .err()
                            .expect("late status was accepted as a bulk string");
                        assert!(
                            matches!(&error,
                                reply::Failure::Decode(value::reply::Decode::Expected {
                                    expected: value::reply::Expectation::Bulk,
                                    actual: value::reply::Actual::Status(bytes),
                                }) if bytes.as_ref() == b"last"
                            ),
                            "wrong late array failure"
                        );
                    }

                    let result = runtime
                        .drive(redis.command::<Groups<'_, '_, '_, 2>, _>(&[b"HGETALL", b"hash"]))
                        .expect("odd pair operation");
                    assert!(
                        matches!(
                            result,
                            Err(reply::Failure::Decode(
                                value::reply::Decode::ArrayMultiple {
                                    width: 2,
                                    actual: 3,
                                }
                            ))
                        ),
                        "an odd array was accepted as key/value pairs"
                    );
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("Redis build")
                        .expect("Redis session")
                },
            );
            reports.events().expect("valid reclaim observations");
            server.finish().expect("finish Redis peer");
        },
    )
    .expect("spawn Redis peer");
}
