use cartel_redis::value::reply::{
    Actual, Decode, Expectation, Failure, Float, Invalid, Kind, Number,
};
use common::{command::scored::*, topology::Prepared};

pub mod common;

#[test]
fn scored_reply_contracts() {
    use Scored::*;
    let cases = [
        Valid, Nested, Short, Odd, Member, Score, Prefix, Suffix, Encoding, Text,
    ];
    Prepared::replies(
        1,
        &cases.map(|case| (REQUEST, case.reply())),
        |runtime, redis| {
            for case in cases {
                let result = runtime
                    .drive((), redis.zrev_range_with_scores(b"board", 0, -1))
                    .expect("ZREVRANGE");
                match (case, result) {
                    (Valid | Nested, Ok(values)) => {
                        let expected = [("alice", 42.5), ("bob", -7.0)];
                        let mut iter = values.iter();
                        for (index, (name, score)) in expected.into_iter().enumerate() {
                            let left = expected.len() - index;
                            assert_eq!(iter.size_hint(), (left, Some(left)));
                            assert_eq!(iter.next(), Some((name.as_bytes(), score)));
                        }
                        for _ in 0..2 {
                            assert_eq!(iter.size_hint(), (0, Some(0)));
                            assert_eq!(iter.next(), None);
                        }
                        let text = values
                            .try_text()
                            .map_err(|e| e.into_parts().1)
                            .expect("valid member text");
                        assert!(text.iter().eq(expected));
                    }
                    (
                        Odd,
                        Err(Failure::Decode(Decode::ArrayMultiple {
                            width: 2,
                            actual: 3,
                        })),
                    ) => {}
                    (
                        Short,
                        Err(Failure::Decode(Decode::ArrayLength {
                            expected: 2,
                            actual: 1,
                        })),
                    ) => {}
                    (
                        Member,
                        Err(Failure::Decode(Decode::Expected {
                            expected: Expectation::Bulk,
                            actual: Actual::Status(bytes),
                        })),
                    ) => {
                        assert_eq!(bytes.as_ref(), b"alice");
                    }
                    (Score | Prefix | Suffix, Err(failure)) => {
                        assert_eq!(failure.kind(), Kind::Number);
                        let Failure::Number(Number::Float {
                            value,
                            cause:
                                Float::Parse {
                                    error,
                                    cause: Some(cause),
                                },
                        }) = failure
                        else {
                            panic!("invalid score cause")
                        };
                        let at = match cause {
                            Invalid::Missing { offset } => (offset, None),
                            Invalid::Byte { offset, actual } => (offset, Some(actual)),
                            _ => panic!("score cause"),
                        };
                        let (text, expected) = match case {
                            Score => ("x.y", (0, Some(b'x'))),
                            Prefix => ("-iNfi", (5, None)),
                            _ => ("+NaN!", (4, Some(b'!'))),
                        };
                        assert_eq!(at, expected);
                        assert_eq!(value.as_ref(), text.as_bytes());
                        assert_eq!(Some(error), text.parse::<f64>().err());
                    }
                    (
                        Encoding,
                        Err(Failure::Number(Number::Float {
                            value,
                            cause:
                                Float::Invalid(Invalid::Byte {
                                    offset: 1,
                                    actual: 0xff,
                                }),
                        })),
                    ) => {
                        assert_eq!(value.as_ref(), b"+\xff");
                    }
                    (Text, Ok(values)) => {
                        let before = values.iter().nth(1).expect("second member").0.as_ptr();
                        let (values, (index, error)) = values
                            .try_text()
                            .err()
                            .expect("invalid member text")
                            .into_parts();
                        assert_eq!((index, error.valid_up_to()), (1, 0));
                        let mut iter = values.iter();
                        assert_eq!(iter.next(), Some((b"alice".as_slice(), 42.5)));
                        let (member, score) = iter.next().expect("unchanged invalid member");
                        assert_eq!(
                            (member, score, member.as_ptr()),
                            (b"\xff".as_slice(), -7.0, before)
                        );
                    }
                    _ => panic!("unexpected scored reply"),
                }
            }
        },
    )
    .expect("Redis peer");
}
