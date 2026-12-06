use crate::common::session::held::{self, Socket as _};
use std::{num::NonZero, time::Duration};

use cartel_redis::{
    client::GeoUnit, client::ops::BitOperation, protocol::parser::frame::Groups, value::reply,
};
use common::{command::restored::SCRIPT, topology};
use dope_test::{
    alloc::{Activity, Tracker},
    harness::peer::TcpScript,
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preserves_wire_and_geo() {
    assert_eq!(GeoUnit::from_bytes(b"km"), GeoUnit::KILOMETERS);
    TcpScript::with(|socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            let mut received = [0; 128];
            for &(request, reply) in SCRIPT {
                socket.exchange(&mut received, request, reply).expect("Redis command");
                if reply == b"*2\r\n*2\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n*-1\r\n" {
                    let mut pong = [b'x'; 128];
                    pong[0] = b'+';
                    pong[126..].copy_from_slice(b"\r\n");
                    socket.exchange(&mut received, held::PING, &pong).expect("full byte allowance");
                }
            }
        }, |server| {
        let reports = topology::Prepared::try_commands(2, server.addr())
            .expect("Redis topology")
            .run(
                |runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    let values = [b"a".as_slice(), b"b".as_slice()];
                    assert!(matches!(runtime.drive(redis.set_px(b"key", b"val", NonZero::new(1250u64).expect("positive TTL"))), Ok(Ok(()))));
                    assert!(matches!(runtime.drive(redis.set_nx(b"key", b"val")), Ok(Ok(true))));
                    assert!(matches!(runtime.drive(redis.set_nx(b"key", b"val")), Ok(Ok(false))));
                    assert!(matches!(runtime.drive(redis.expire(b"key", 60)), Ok(Ok(true))));
                    assert!(matches!(runtime.drive(redis.incr_by_float(b"key", 1.25)), Ok(Ok(value)) if value == 2.5));
                    assert!(matches!(runtime.drive(redis.zrange_by_score(b"board", f64::NEG_INFINITY, f64::INFINITY)),
                        Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    assert!(matches!(runtime.drive(redis.rpop(b"list")), Ok(Ok(None))));
                    assert!(matches!(runtime.drive(redis.lrange(b"list", 0, -1)),
                        Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    assert!(matches!(runtime.drive(redis.geo_add(b"map", 1.25, -2.5, b"a")), Ok(Ok(1))));
                    assert!(matches!(runtime.drive(redis.geo_dist(b"map", b"a", b"b", None)), Ok(Ok(None))));
                    assert!(matches!(runtime.drive(redis.geo_dist(b"map", b"a", b"b", Some(GeoUnit::METERS))),
                        Ok(Ok(Some(value))) if value == 4.25));
                    assert!(matches!(runtime.drive(redis.geo_dist(b"map", b"a", b"b", Some(GeoUnit::from_bytes(b"yards")))),
                        Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR unsupported unit"));
                    let coords = runtime.drive(redis.geo_pos(b"map", &values))
                        .expect("coordinate operation").ok().expect("coordinate reply");
                    assert!(matches!(runtime.drive(redis.ping()), Ok(Ok(()))));
                    let usage = Tracker::begin();
                    assert_eq!(coords.len(), 2);
                    assert!(!coords.is_empty());
                    let mut iter = coords.iter();
                    let first = iter.next().expect("first member").expect("known member");
                    assert_eq!((first.longitude, first.latitude), (1.25, -2.5));
                    assert!(matches!(iter.next(), Some(None)));
                    assert!(iter.next().is_none());
                    assert_eq!(usage.finish(), Activity::default());
                    assert!(matches!(runtime.drive(redis.geo_search_radius(
                        b"map", first.longitude, first.latitude, 3.5, GeoUnit::KILOMETERS,
                    )), Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    drop(coords);
                    assert!(matches!(runtime.drive(redis.geo_pos(b"map", &values[..1])),
                        Ok(Err(reply::Failure::Decode(reply::Decode::ArrayLength {
                            expected: 2, actual: 1,
                        })))));
                    assert!(matches!(runtime.drive(redis.geo_pos(b"map", &values[..1])),
                        Ok(Err(reply::Failure::Decode(reply::Decode::Expected {
                            expected: reply::Expectation::ArrayOrNil,
                            actual: reply::Actual::Status(value),
                        }))) if value.as_ref() == b"bad"));
                    let error = runtime.drive(redis.geo_pos(b"map", &values))
                        .expect("invalid coordinate operation").err().expect("late malformed latitude");
                    assert!(matches!(runtime.drive(redis.geo_pos(b"map", &[])),
                        Ok(Ok(found)) if found.is_empty() && found.iter().next().is_none()));
                    assert!(matches!(error,
                        reply::Failure::Number(reply::Number::Float {
                            value,
                            cause: reply::Float::Parse {
                                cause: Some(reply::Invalid::Byte { offset: 0, actual: b'x' }),
                                ..
                            },
                        }) if value.as_ref() == b"x.y"));
                    assert!(matches!(runtime.drive(redis.key_type(b"key")).expect("TYPE operation"),
                        Ok(value) if value.as_ref() == b"string"));
                    assert!(matches!(runtime.drive(redis.key_type(b"key")).expect("TYPE operation"),
                        Err(reply::Failure::Decode(reply::Decode::Expected {
                            expected: reply::Expectation::TypeName,
                            actual: reply::Actual::Ok,
                        }))));
                    assert!(matches!(runtime.drive(redis.debug_object(b"key")), Ok(Ok(value)) if value.as_ref() == b"OK"));
                    assert!(matches!(runtime.drive(redis.scan_keys(17, Some(b"a*"), Some(100))), Ok(Ok(_))));
                    let scan = runtime.drive(redis.zscan(b"board", 17, None, Some(100)))
                        .expect("ZSCAN operation").ok().expect("ZSCAN reply");
                    assert_eq!(scan.cursor(), 23);
                    assert!(scan.keys().iter().eq([
                        [b"a".as_slice()], [b"2.5".as_slice()], [b"b".as_slice()], [b"-1".as_slice()]
                    ]));
                    drop(scan);
                    assert!(matches!(runtime.drive(redis.ping()), Ok(Ok(()))));
                    let nested = runtime.drive(redis.ping())
                        .expect("nested error operation");
                    assert!(matches!(runtime.drive(redis.ping()), Ok(Ok(()))));
                    assert!(matches!(nested, Err(reply::Failure::Server(value))
                        if value.as_ref() == b"ERR first"));
                    let fields = [(b"\0".as_slice(), b"".as_slice())];
                    assert!(matches!(runtime.drive(redis.xadd(b"key", b"*", &fields)), Ok(Ok(value)) if value.as_ref() == b"1-0"));
                    let field = b"field".as_slice();
                    assert!(matches!(runtime.drive(redis.xadd_fields(b"key", b"*", &[field])), Ok(Err(reply::Failure::Server(value)))
                        if value.as_ref() == b"ERR wrong number of arguments for 'xadd' command"));
                    let ids = [String::from("1-0"), String::from("2-0")];
                    assert!(matches!(runtime.drive(redis.xdel(b"key", &ids)), Ok(Ok(2))));
                    let ack = redis.xack(b"key", b"group", &ids);
                    drop(ids);
                    assert!(matches!(runtime.drive(ack), Ok(Ok(2))));
                    assert!(matches!(runtime.drive(redis.zadd_existing(b"board", 0.0, String::from("missing"))), Ok(Ok(0))));
                    assert!(matches!(runtime.drive(redis.dump(b"key")),
                        Ok(Ok(Some(value))) if value.as_ref() == b"\0\xff"));
                    let user = runtime.drive(redis.acl_get_user(b"user"))
                        .expect("ACL operation").ok().expect("ACL reply");
                    assert!(matches!(user.value(), cartel_redis::value::Event::Nil));
                    let empty = user.decode::<Groups<1>>()
                        .map_err(|failure| failure.kind())
                        .expect("nil bulk array");
                    let (empty, length) = empty.try_exact::<1>().err().expect("empty array width").into_parts();
                    assert_eq!((length.width, length.actual), (1, 0));
                    assert!(empty.is_empty());
                    drop(empty);
                    let rules = [b"on".as_slice(), b">s\0".as_slice()];
                    assert!(matches!(runtime.drive(redis.acl_set_user(b"user", &rules)),
                        Ok(Err(reply::Failure::Server(value)))
                            if value.as_ref() == b"ERR invalid ACL rule"));
                    assert!(matches!(runtime.drive(redis.info_section(None)),
                        Ok(Ok(value)) if value.as_ref() == b"all"));
                    assert!(matches!(runtime.drive(redis.scan_keys(0, None, Some(0))),
                        Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR syntax error"));
                    assert!(matches!(runtime.drive(redis.set_ex(b"k", b"v", Duration::ZERO)), Ok(Ok(()))));
                    assert!(matches!(runtime.drive(redis.set_px(b"k", b"v", Duration::MAX)),
                        Ok(Err(reply::Failure::Server(value))) if value.as_ref() == b"ERR value is not an integer or out of range"));
                    assert!(matches!(runtime.drive(redis.bit_op(BitOperation::XOR, b"d", &values)), Ok(Ok(8))));
                },
            );
        reports.events().expect("valid reclaim observations");
        server.finish().expect("Redis peer completion");
        }).expect("Redis peer");
}
