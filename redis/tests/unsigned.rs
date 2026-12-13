use cartel_redis::client::ops::{Counters, Keys};
use cartel_redis::value::reply::{Decode, Failure, Invalid, Number};
use common::{command::unsigned, topology::Prepared};
use dope_fiber::session::Drive as _;

pub mod common;

#[test]
fn unsigned_domain() {
    Prepared::replies(1, &unsigned::SCRIPT, |runtime, redis| {
        runtime
            .drive((), dope_fiber::fiber!('_ => async move {
                let eval = &(b"0", &[] as &[&[u8]], &[] as &[&[u8]]);
                assert!(matches!(redis.scan_keys(0, None, None).await,
                    Ok(scan) if scan.cursor() == u64::MAX && scan.keys().is_empty()));
                assert!(matches!(redis.scan_keys(0, None, None).await,
                    Err(Failure::Decode(Decode::NegativeCursor(-1)))));
                assert_eq!(Prepared::ok(redis.eval::<u64>(eval).await), u64::MAX);
                assert_eq!(Prepared::ok(redis.eval::<Option<u64>>(eval).await), Some(u64::MAX));
                assert!(matches!(redis.eval::<u64>(eval).await,
                    Err(Failure::Number(Number::Integer {
                        value,
                        cause: Invalid::Overflow { offset: 19 },
                    })) if value.as_ref() == b"18446744073709551616x"));
                assert!(matches!(redis.eval::<Option<u64>>(eval).await,
                    Err(Failure::Decode(Decode::NegativeInteger(-1)))));
                assert_eq!(Prepared::ok(redis.eval::<i64>(eval).await), i64::MIN);
                for expected in [None, Some(-13)] {
                    assert_eq!(Prepared::ok(redis.eval::<Option<i64>>(eval).await), expected);
                }
                for by in [i64::MIN, i64::MAX] {
                    assert_eq!(Prepared::ok(redis.incr_by(b"key", by).await), by);
                }
                assert!(matches!(redis.scan_keys(u64::MAX, None, None).await,
                    Ok(scan) if scan.cursor() == 0 && scan.keys().is_empty()));
                for by in [
                    -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX, f64::from_bits(1),
                ] {
                    assert_eq!(Prepared::ok(redis.incr_by_float(b"k", by).await), 0.0);
                }
            }))
            .expect("numeric commands");
    })
    .expect("Redis peer");
}
