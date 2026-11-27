use cartel_redis::protocol::parser::storage;
use std::{convert, mem::MaybeUninit, time::Duration};

use cartel_redis::{
    value,
    value::{
        list::{bulks, pair},
        reply,
    },
};
use common::{command::list::*, topology};
use dope_fiber::BlockOn as _;
use dope_test::harness::peer::TcpScript;

type Failure<'b, 'd> = reply::Failure<cartel_redis::Error<'d>, value::Bytes<'b, 'd>>;

pub mod common;

fn run(case: List) {
    let request = case.request();
    let reply = case.reply();
    TcpScript::with(
        move |socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            let mut received = vec![0_u8; request.len()];
            socket.read_exact(&mut received).expect("Redis request");
            assert_eq!(received, request);
            socket.write_all(reply).expect("Redis response");
        },
        |server| {
            let address = server.addr();

            {
                let reports = topology::run(
                    try_config(1).expect("list configuration"),
                    address,
                    |mut runtime| {
                        let redis = runtime.root_client();

                        assert!(matches!(runtime.block_on(redis.wait_active()), Ok(Ok(()))));
                        match case {
                            List::Optional => {
                                let fields = [b"a".as_slice(), b"b".as_slice()];
                                let values = runtime
                                    .block_on(redis.slices::<bulks::Optional<'_, '_, '_>, _>(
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
                                    let remaining = expected.len() - index;
                                    assert_eq!(iter.len(), remaining);
                                    assert_eq!(iter.size_hint(), (remaining, Some(remaining)));
                                    assert_eq!(iter.next(), Some(value));
                                }
                                assert_eq!(iter.len(), 0);
                                assert_eq!(iter.size_hint(), (0, Some(0)));
                                assert_eq!(iter.next(), None);
                            }
                            List::Array
                            | List::ArrayProof
                            | List::ArrayEmpty
                            | List::ArrayLate
                            | List::ArrayVisit => {
                                let result = runtime.block_on(
                                    redis.command::<bulks::Groups<'_, '_, '_, 1>, _>(&[
                                        b"SMEMBERS",
                                        b"set",
                                    ]),
                                );
                                let result = result.expect("test operation must succeed");
                                check_array_case(case, result);
                            }
                            List::Pairs | List::PairsOdd | List::PairsLate => {
                                let result = runtime.block_on(
                                    redis.command::<bulks::Groups<'_, '_, '_, 2>, _>(&[
                                        b"HGETALL", b"hash",
                                    ]),
                                );
                                let result = result.expect("test operation must succeed");
                                check_pairs_case(case, result);
                            }
                        }
                    },
                );
                reports.events().expect("valid reclaim observations");
            };
            server.finish().expect("finish Redis peer");
        },
    )
    .expect("spawn Redis peer");
}

fn check_array(result: Result<bulks::Groups<'_, '_, '_, 1>, Failure<'_, '_>>) {
    let values = result.ok().expect("scoped test operation must succeed");
    assert_eq!(values.len(), 3);
    assert!(!values.is_empty());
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
    let mut place = MaybeUninit::uninit();
    let row = exact.row(&mut place);
    let [a, b, c] = row.values();
    assert_eq!(a.len() + b.len() + c.len(), 11);
}

fn check_array_proof(result: Result<bulks::Groups<'_, '_, '_, 1>, Failure<'_, '_>>) {
    let values = result.ok().expect("bulk reply");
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
    let error = row.fail::<_, convert::Infallible>(bulks::Select::at::<1>(17));
    assert!(
        matches!(error, pair::VisitError::Value { value, error: 17 } if value.as_ref() == b"five")
    );
}

fn check_array_empty(result: Result<bulks::Groups<'_, '_, '_, 1>, Failure<'_, '_>>) {
    let (values, error) = result
        .ok()
        .expect("empty reply")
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

fn check_array_late(result: Result<bulks::Groups<'_, '_, '_, 1>, Failure<'_, '_>>) {
    let error = result
        .err()
        .expect("late status was accepted as a bulk string");
    assert!(
        matches!(&error,
            value::reply::Failure::Decode(value::reply::Decode::Expected {
                expected: value::reply::Expectation::Bulk,
                actual: value::reply::Actual::Status(bytes),
            }) if bytes.as_ref() == b"last"
        ),
        "wrong late array failure"
    );
}

fn check_array_visit(result: Result<bulks::Groups<'_, '_, '_, 1>, Failure<'_, '_>>) {
    let values = result.ok().expect("scoped test operation must succeed");
    let mut place = MaybeUninit::uninit();
    let row = values
        .first(&mut place)
        .continue_value()
        .expect("first row");
    let row = row.advance().continue_value().expect("second row");
    assert_eq!(row.values(), [b"two".as_slice()]);
    let index = row.index();
    let bulks::Rejected { value, error } = row.take::<0, _>(index);
    assert_eq!(error, 1);
    assert_eq!(value.as_ref(), b"two");
}

fn check_pairs(result: Result<bulks::Groups<'_, '_, '_, 2>, Failure<'_, '_>>) {
    let values = result.ok().expect("scoped test operation must succeed");
    assert_eq!(values.len(), 2);
    assert!(!values.is_empty());
    let mut iter = values.iter();
    assert_eq!(iter.size_hint(), (2, Some(2)));
    assert_eq!(iter.next(), Some([&b"a"[..], &b"1"[..]]));
    assert_eq!(iter.next(), Some([&b"b"[..], &b"2"[..]]));
    assert_eq!(iter.size_hint(), (0, Some(0)));
    assert_eq!(iter.next(), None);
    assert_eq!(iter.next(), None);
}

fn check_pairs_odd(result: Result<bulks::Groups<'_, '_, '_, 2>, Failure<'_, '_>>) {
    assert!(
        matches!(
            result,
            Err(value::reply::Failure::Decode(
                value::reply::Decode::ArrayMultiple {
                    width: 2,
                    actual: 3,
                }
            ))
        ),
        "an odd array was accepted as key/value pairs"
    );
}

fn check_pairs_late(result: Result<bulks::Groups<'_, '_, '_, 2>, Failure<'_, '_>>) {
    let error = result
        .err()
        .expect("late status was accepted as a pair value");
    assert!(
        matches!(&error,
            value::reply::Failure::Decode(value::reply::Decode::Expected {
                expected: value::reply::Expectation::Bulk,
                actual: value::reply::Actual::Status(bytes),
            }) if bytes.as_ref() == b"last"
        ),
        "wrong late pair failure"
    );
}

#[test]
fn optional_retries_width() {
    run(List::Optional);
}

#[test]
fn array() {
    run(List::Array);
}

#[test]
fn array_keeps_failure() {
    run(List::ArrayProof);
}

#[test]
fn empty_chunks_keep_width() {
    run(List::ArrayEmpty);
}

#[test]
fn array_rejects_late_kind() {
    run(List::ArrayLate);
}

#[test]
fn array_retains_failure() {
    run(List::ArrayVisit);
}

#[test]
fn pairs() {
    run(List::Pairs);
}

#[test]
fn pairs_reject_odd() {
    run(List::PairsOdd);
}

#[test]
fn pairs_reject_late_kind() {
    run(List::PairsLate);
}

fn check_array_case<'s, 'b, 'd>(
    case: List,
    result: Result<bulks::Groups<'s, 'b, 'd, 1>, Failure<'b, 'd>>,
) {
    match case {
        List::Array => check_array(result),
        List::ArrayProof => check_array_proof(result),
        List::ArrayEmpty => check_array_empty(result),
        List::ArrayLate => check_array_late(result),
        List::ArrayVisit => check_array_visit(result),
        _ => panic!("pair case entered array assertion"),
    }
}

fn check_pairs_case<'s, 'b, 'd>(
    case: List,
    result: Result<bulks::Groups<'s, 'b, 'd, 2>, Failure<'b, 'd>>,
) {
    match case {
        List::Pairs => check_pairs(result),
        List::PairsOdd => check_pairs_odd(result),
        List::PairsLate => check_pairs_late(result),
        _ => panic!("array case entered pair assertion"),
    }
}
