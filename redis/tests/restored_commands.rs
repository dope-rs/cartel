use std::{num::NonZero, time::Duration};

use cartel_redis::{
    client::GeoUnit, client::ops::BitOperation, protocol::parser::frame, value::reply,
};
use common::{command::restored::SCRIPT, topology::Prepared};
use dope_test::alloc::{Activity, Tracker};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preserves_wire_and_geo() {
    assert_eq!(GeoUnit::from_bytes(b"km"), GeoUnit::KILOMETERS);
    Prepared::replies(2, SCRIPT, |runtime, redis| {
        runtime.drive((), dope_fiber::fiber!('_ => async move {
            let values = [b"a".as_slice(), b"b".as_slice()];
            let members = values.map(|value| [value]);
            redis.set_px(b"key", b"val", NonZero::new(1250u64).expect("positive TTL")).await.expect("SET PX");
            assert!(redis.set_nx(b"key", b"val").await.expect("SET NX"));
            assert!(!redis.set_nx(b"key", b"val").await.expect("SET NX"));
            assert!(redis.expire(b"key", 60).await.expect("EXPIRE"));
            assert_eq!(redis.incr_by_float(b"key", 1.25).await.expect("INCRBYFLOAT"), 2.5);
            assert!(redis.zrange_by_score(b"board", f64::NEG_INFINITY, f64::INFINITY)
                .await.expect("ZRANGEBYSCORE").iter().eq(members));
            assert!(redis.rpop(b"list").await.expect("RPOP").is_none());
            assert!(redis.lrange(b"list", 0, -1).await.expect("LRANGE").iter().eq(members));
            assert_eq!(redis.geo_add(b"map", 1.25, -2.5, b"a").await.expect("GEOADD"), 1);
            assert_eq!(redis.geo_dist(b"map", b"a", b"b", None).await.expect("GEODIST"), None);
            assert_eq!(redis.geo_dist(b"map", b"a", b"b", Some(GeoUnit::METERS)).await.expect("GEODIST"), Some(4.25));
            assert!(matches!(redis.geo_dist(b"map", b"a", b"b", Some(GeoUnit::from_bytes(b"yards"))).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR unsupported unit"));
            let coords = redis.geo_pos(b"map", &values).await.expect("coordinate reply");
            redis.ping().await.expect("PING");
            let usage = Tracker::begin();
            assert_eq!(coords.len(), 2);
            assert!(!coords.is_empty());
            let mut iter = coords.iter();
            let first = iter.next().expect("first member").expect("known member");
            assert_eq!((first.longitude, first.latitude), (1.25, -2.5));
            assert!(matches!(iter.next(), Some(None)));
            assert!(iter.next().is_none());
            assert_eq!(usage.finish(), Activity::default());
            assert!(redis.geo_search_radius(
                b"map", first.longitude, first.latitude, 3.5, GeoUnit::KILOMETERS,
            ).await.expect("GEOSEARCH").iter().eq(members));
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
            assert_eq!(redis.key_type(b"key").await.expect("TYPE").as_ref(), b"string");
            assert!(matches!(redis.key_type(b"key").await,
                Err(reply::Failure::Decode(reply::Decode::Expected {
                    expected: reply::Expectation::TypeName,
                    actual: reply::Actual::Ok,
                }))));
            assert_eq!(redis.debug_object(b"key").await.expect("DEBUG OBJECT").as_ref(), b"OK");
            redis.scan_keys(17, Some(b"a*"), Some(100)).await.expect("SCAN");
            let scan = redis.zscan_measured(b"board", 17, None, Some(100)).await.expect("ZSCAN reply");
            assert_eq!((scan.cursor(), scan.column_bytes()), (23, [2]));
            assert!(scan.keys().iter().eq([
                [b"a".as_slice()], [b"2.5".as_slice()], [b"b".as_slice()], [b"-1".as_slice()]
            ]));
            drop(scan);
            redis.ping().await.expect("PING");
            let nested = redis.ping().await;
            redis.ping().await.expect("PING");
            assert!(matches!(nested, Err(reply::Failure::Server(value))
                if value.as_ref() == b"ERR first"));
            let fields = [(b"\0".as_slice(), b"".as_slice())];
            assert_eq!(redis.xadd(b"key", b"*", &fields).await.expect("XADD").as_ref(), b"1-0");
            let field = b"field".as_slice();
            assert!(matches!(redis.xadd_fields(b"key", b"*", &[field]).await, Err(reply::Failure::Server(value))
                if value.as_ref() == b"ERR wrong number of arguments for 'xadd' command"));
            let ids = [String::from("1-0"), String::from("2-0")];
            assert_eq!(redis.xdel(b"key", &ids).await.expect("XDEL"), 2);
            let ack = redis.xack(b"key", b"group", &ids);
            drop(ids);
            assert_eq!(ack.await.expect("XACK"), 2);
            assert_eq!(redis.zadd_existing(b"board", 0.0, String::from("missing")).await.expect("ZADD XX"), 0);
            assert!(redis.get(b"key").await.expect("GET").is_none());
            assert!(matches!(redis.dump(b"key").await, Ok(Some(value)) if value.as_ref() == b"\0\xff"));
            let get_user = || redis.acl_get_user(b"user");
            assert!(matches!(get_user().await, Err(reply::Failure::Server(bytes)) if bytes.as_ref() == b"ERR \xff"));
            let user = get_user().await.expect("ACL reply");
            assert!(matches!(user.value(), cartel_redis::value::Event::Nil));
            let Ok(user) = user.decode::<frame::Reply>();
            let empty = user.decode::<frame::Groups<1>>()
                .expect("nil bulk array");
            let (empty, length) = empty.try_exact::<1>().err().expect("empty array width").into_parts();
            assert_eq!((length.width, length.actual), (1, 0));
            assert!(empty.is_empty());
            drop(empty);
            let rules = [b"on".as_slice(), b">s\0".as_slice()];
            assert!(matches!(redis.acl_set_user(b"user", &rules).await,
                Err(reply::Failure::Server(value))
                    if value.as_ref() == b"ERR invalid ACL rule"));
            assert_eq!(redis.info_section(None).await.expect("INFO").as_ref(), b"all");
            assert!(matches!(redis.scan_keys(0, None, Some(0)).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR syntax error"));
            redis.set_ex(b"k", b"v", Duration::ZERO).await.expect("SET EX");
            assert!(matches!(redis.set_px(b"k", b"v", Duration::MAX).await,
                Err(reply::Failure::Server(value)) if value.as_ref() == b"ERR value is not an integer or out of range"));
            assert_eq!(redis.bit_op(BitOperation::XOR, b"d", &values).await.expect("BITOP"), 8);
            let profile: &[(&[u8], &[u8])] = &[(b"name", b"alice"), (b"age", b"30")];
            assert_eq!(redis.hset_multi(b"u:1", profile).await.expect("HSET"), 2);
            assert_eq!(redis.hincr_by(b"counters", b"a", -5).await.expect("HINCRBY"), -5);
            assert_eq!(redis.del(&[b"a", b"bb", b"ccc"]).await.expect("DEL"), 3);
            assert_eq!(redis.zadd(b"lb", 3.5, b"alice").await.expect("ZADD"), 1);
            assert_eq!(redis.lpush(b"q", &[b"x", b"y"]).await.expect("LPUSH"), 2);
            redis.rename(b"a", b"b").await.expect("RENAME");
            assert!(matches!(redis.cmd::<()>(&[b"CLUSTER", b"SLOTS"]).await,
                Err(reply::Failure::Server(bytes)) if bytes.as_ref() == b"ERR This instance has cluster support disabled"));
        })).expect("Redis command driver");
    }).expect("Redis peer");
}
