use dope_fiber::session::Drive as _;
use std::{num::NonZero, time::Duration};

use crate::common::{command::restored::SCRIPT, topology::Prepared};
use cartel_redis::client::ops::{
    Acl, Bits, Counters, Geo, Hashes, Keys, Lists, Server, Sorted, Streams, Strings,
};
use cartel_redis::{
    client::GeoUnit,
    client::ops::BitOperation,
    protocol::parser::frame,
    value::{list::Scan, reply},
};
use dope_test::alloc::{Activity, Tracker};

#[test]
fn preserves_wire_and_geo() {
    Prepared::replies(2, SCRIPT, |runtime, redis| {
        runtime.drive((), dope_fiber::fiber!('_ => async move {
            let values = [b"a".as_slice(), b"b".as_slice()];
            let members = values.map(|value| [value]);
            let ttl = NonZero::new(1250u64).expect("positive TTL");
            Prepared::ok(redis.set_px(b"key", b"val", ttl).await);
            for expected in [true, false] {
                assert_eq!(Prepared::ok(redis.set_nx(b"key", b"val").await), expected);
            }
            assert!(Prepared::ok(redis.expire(b"key", 60).await));
            assert_eq!(Prepared::ok(redis.incr_by_float(b"key", 1.25).await), 2.5);
            let range = redis.zrange_by_score(b"board", f64::NEG_INFINITY, f64::INFINITY);
            assert!(Prepared::ok(range.await).iter().eq(members));
            assert!(Prepared::ok(redis.rpop(b"list").await).is_none());
            assert!(Prepared::ok(redis.lrange(b"list", 0, -1).await).iter().eq(members));
            assert_eq!(Prepared::ok(redis.geo_add(b"map", 1.25, -2.5, b"a").await), 1);
            for (unit, expected) in [(None, None), (Some(GeoUnit::from_bytes(b"m")), Some(4.25))] {
                assert_eq!(Prepared::ok(redis.geo_dist(b"map", b"a", b"b", unit).await), expected);
            }
            assert!(matches!(redis.geo_dist(b"map", b"a", b"b", Some(GeoUnit::from_bytes(b"yards"))).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR unsupported unit"));
            let coords = Prepared::ok(redis.geo_pos(b"map", &values).await);
            Prepared::ok(redis.ping().await);
            let usage = Tracker::begin();
            assert_eq!(coords.len(), 2);
            assert!(!coords.is_empty());
            let mut iter = coords.iter();
            let first = iter.next().expect("first member").expect("known member");
            assert_eq!((first.longitude, first.latitude), (1.25, -2.5));
            assert!(matches!(iter.next(), Some(None)));
            assert!(iter.next().is_none());
            assert_eq!(usage.finish(), Activity::default());
            let search = redis.geo_search_radius(
                b"map", first.longitude, first.latitude, 3.5, GeoUnit::from_bytes(b"km"),
            );
            assert!(Prepared::ok(search.await).iter().eq(members));
            drop(coords);
            assert!(matches!(redis.geo_pos(b"map", &values[..1]).await,
                Err(reply::Failure::Decode(reply::Decode::ArrayLength {
                    expected: 2, actual: 1,
                }))));
            assert!(matches!(redis.geo_pos(b"map", &values[..1]).await,
                Err(reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::ArrayOrNil,
                    actual: reply::Actual::Status(value),
                })) if value.as_ref() == b"bad"));
            let error = redis.geo_pos(b"map", &values).await.err().expect("late malformed latitude");
            assert!(matches!(redis.geo_pos(b"map", &[]).await,
                Ok(found) if found.is_empty() && found.iter().next().is_none()));
            assert!(matches!(error,
                reply::Failure::Number(reply::Number::Float {
                    value,
                    cause: reply::Float::Parse {
                        cause: Some(reply::Invalid::Byte { offset: 0, actual: b'x' }),
                        ..
                    },
                }) if value.as_ref() == b"x.y"));
            assert_eq!(Prepared::ok(redis.key_type(b"key").await).as_ref(), b"string");
            assert!(matches!(redis.key_type(b"key").await,
                Err(reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::TypeName,
                    actual: reply::Actual::Ok,
                }))));
            assert_eq!(Prepared::ok(redis.debug_object(b"key").await).as_ref(), b"OK");
            Prepared::ok(redis.scan_keys(17, Some(b"a*"), Some(100)).await);
            let scan = Prepared::ok(redis.zscan_measured(b"board", 17, None, Some(100)).await);
            assert_eq!((scan.cursor(), scan.column_bytes()), (23, [2]));
            assert!(scan.keys().iter().eq([
                [b"a".as_slice()], [b"2.5".as_slice()], [b"b".as_slice()], [b"-1".as_slice()]
            ]));
            drop(scan);
            const WIDE: usize = (u32::MAX as usize).saturating_add(1);
            let page: &[&[u8]; 5] = &[b"ZSCAN", b"board", b"17", b"COUNT", b"100"];
            assert_eq!(Prepared::ok(redis.command::<Scan<3, 2>, _>(page).await).column_bytes(), [3, 3]);
            assert_eq!(Prepared::ok(redis.command::<Scan<WIDE, 1>, _>(page).await).column_bytes(), [1]);
            assert!(matches!(redis.command::<Scan<3, 2>, _>(page).await,
                Err(reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::Bulk,
                    actual: reply::Actual::Ok,
                }))));
            Prepared::ok(redis.ping().await);
            let nested = redis.ping().await;
            Prepared::ok(redis.ping().await);
            assert!(matches!(nested, Err(reply::Failure::Server(value))
                if value.as_ref() == b"ERR first"));
            let fields = [(b"\0".as_slice(), b"".as_slice())];
            assert_eq!(Prepared::ok(redis.xadd(b"key", b"*", &fields).await).as_ref(), b"1-0");
            let field = b"field".as_slice();
            assert!(matches!(redis.xadd_fields(b"key", b"*", &[field]).await, Err(reply::Failure::Server(value))
                if value.as_ref() == b"ERR wrong number of arguments for 'xadd' command"));
            let ids = [String::from("1-0"), String::from("2-0")];
            assert_eq!(Prepared::ok(redis.xdel(b"key", &ids).await), 2);
            let ack = redis.xack(b"key", b"group", &ids);
            drop(ids);
            assert_eq!(Prepared::ok(ack.await), 2);
            assert_eq!(Prepared::ok(redis.zadd_existing(b"board", 0.0, String::from("missing")).await), 0);
            assert!(Prepared::ok(redis.get(b"key").await).is_none());
            assert!(matches!(redis.dump(b"key").await, Ok(Some(value)) if value.as_ref() == b"\0\xff"));
            let get_user = || redis.acl_get_user(b"user");
            assert!(matches!(get_user().await, Err(reply::Failure::Server(bytes)) if bytes.as_ref() == b"ERR \xff"));
            let user = Prepared::ok(get_user().await);
            assert!(matches!(user.value(), cartel_redis::value::Event::Nil));
            let Ok(user) = user.decode::<frame::Reply>();
            let empty = Prepared::ok(user.decode::<frame::Groups<1>>());
            let (empty, length) = empty.try_exact::<1>().err().expect("empty array width").into_parts();
            assert_eq!((length.width, length.actual), (1, 0));
            assert!(empty.is_empty());
            drop(empty);
            let rules = [b"on".as_slice(), b">s\0".as_slice()];
            assert!(matches!(redis.acl_set_user(b"user", &rules).await,
                Err(reply::Failure::Server(value))
                    if value.as_ref() == b"ERR invalid ACL rule"));
            assert_eq!(Prepared::ok(redis.info_section(None).await).as_ref(), b"all");
            assert!(matches!(redis.scan_keys(0, None, Some(0)).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR syntax error"));
            Prepared::ok(redis.set_ex(b"k", b"v", Duration::ZERO).await);
            assert!(matches!(redis.set_px(b"k", b"v", Duration::MAX).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR value is not an integer or out of range"));
            assert_eq!(Prepared::ok(redis.bit_op(BitOperation::from_bytes(b"XOR"), b"d", &values).await), 8);
            let profile: &[(&[u8], &[u8])] = &[(b"name", b"alice"), (b"age", b"30")];
            assert_eq!(Prepared::ok(redis.hset_multi(b"u:1", profile).await), 2);
            assert_eq!(Prepared::ok(redis.hincr_by(b"counters", b"a", -5).await), -5);
            assert_eq!(Prepared::ok(redis.del(&[b"a", b"bb", b"ccc"]).await), 3);
            assert_eq!(Prepared::ok(redis.zadd(b"lb", 3.5, b"alice").await), 1);
            assert_eq!(Prepared::ok(redis.lpush(b"q", &[b"x", b"y"]).await), 2);
            Prepared::ok(redis.rename(b"a", b"b").await);
            assert!(matches!(redis.command::<(), _>(&[b"CLUSTER", b"SLOTS"]).await,
                Err(reply::Failure::Server(bytes)) if bytes.as_ref() == b"ERR This instance has cluster support disabled"));
        })).expect("Redis command driver");
    }).expect("Redis peer");
}

#[test]
fn eval_owned() {
    use crate::common::command::scripts::*;
    use cartel_redis::{
        Bytes, Error, Value,
        client::{
            GeoCoord,
            ops::scripts::{self, Invocation},
        },
        value,
    };
    use frame::Reply;
    use o3::buffer::storage::Shared;
    use reply::{Actual, Decode, Expectation, Failure};
    use std::cell::Cell;

    let mut escaped = None;
    Prepared::replies(2, EVAL_OWNED, |runtime, redis| {
        let result = runtime.drive((), dope_fiber::fiber!('_ => async move {
            let keys = vec![b"event:42".to_vec(), vec![0, 1, 2]];
            let args = vec![b"first".to_vec(), b"second".to_vec()];
            let call = (RETURN_17, &keys, &args);
            let pair = || redis.eval::<(Bytes, Bytes)>(&call);
            let coords = || redis.eval::<GeoCoord>(&call);
            let mut conn = redis.connection().await
                .unwrap_or_else(|e| panic!("leased connection: {:?}", e.diagnostic()));
            let rows = [
                Segmented { len: 8, chunks: [b"event:".as_slice(), b"42"] },
                Segmented { len: 3, chunks: [b"\0".as_slice(), b"\x01\x02"] },
            ];
            let items = Cell::new(rows.as_slice());
            let split = scripts::Prepared::try_new(RETURN_17, Rows { count: 2, items: &items }, args.as_slice())
                .expect("segmented keys");
            let prepared = call.prepare().expect("prepared EVAL");
            assert_eq!(Prepared::ok(conn.eval::<i64>(&split).await), 17);
            let reply = Prepared::ok(conn.eval::<Reply>(&prepared).await);
            drop(conn);
            assert!(matches!(reply.value(),
                value::Event::Error(bytes) if bytes.as_ref() == b"ERR retained"));
            assert!(matches!(reply.decode::<Value>(),
                Err(Failure::Server(cause)) if cause.as_ref() == b"ERR retained"));
            let (first, second) = Prepared::ok(pair().await);
            assert_eq!(Prepared::ok(coords().await), GeoCoord::new(1.25, -2.0));
            assert!(matches!(pair().await, Err(Failure::Decode(Decode::Expected {
                expected: Expectation::Bulk, actual: Actual::Array { len: 3 },
            }))));
            assert_eq!(first.as_ref(), b"first");
            drop(first);
            assert!(matches!(coords().await, Err(Failure::Decode(Decode::Expected {
                expected: Expectation::Float, actual: Actual::Array { len: 3 },
            }))));
            assert_eq!(second.as_ref(), b"second");
            drop(second);
            let empty = b"".as_slice();
            for (left, right) in [(empty, b"r".as_slice()), (b"l", empty), (empty, empty)] {
                let (a, b) = Prepared::ok(pair().await);
                assert_eq!((a.as_ref(), b.as_ref()), (left, right));
            }
            let reply = Prepared::ok(redis.eval::<Reply>(&call).await);
            assert!(matches!(Tracker::fail_after(1, || reply.decode::<Value>()),
                Err(Failure::Control(Error::Allocation(o3::alloc::Error::Exhausted)))));
            let frame = redis.acquire().await
                .unwrap_or_else(|e| panic!("frame: {:?}", e.diagnostic()));
            let value = Prepared::ok(frame.eval::<Value>(&prepared).await);
            let info = Prepared::ok(redis.info_owned(b"server").await);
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
