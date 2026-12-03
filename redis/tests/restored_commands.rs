use crate::common::session::held;
use std::{num::NonZero, time::Duration};

use cartel_redis::{
    protocol::parser::frame::raw::Groups,
    request::encode::format_float,
    value::{
        Bytes, Reply,
        list::{Scan, coords::Coordinates},
        reply,
    },
};
use common::{
    command::{list, restored::SCRIPT},
    topology,
};
use dope_test::{
    alloc::{Activity, Tracker},
    harness::peer::TcpScript,
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preserves_wire_and_geo() {
    TcpScript::with(|socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            let mut received = [0; 128];
            for (request, reply) in SCRIPT {
                let received = &mut received[..request.len()];
                socket.read_exact(received).expect("Redis request");
                assert_eq!(received, request);
                socket.write_all(reply).expect("Redis response");
                if reply == b"*2\r\n*2\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n*-1\r\n" {
                    let ping = &mut received[..held::PING.len()];
                    socket.read_exact(ping).expect("held coordinate ping");
                    assert_eq!(ping, held::PING);
                    let mut pong = [b'x'; 128];
                    pong[0] = b'+';
                    pong[126..].copy_from_slice(b"\r\n");
                    socket.write_all(&pong).expect("full byte allowance");
                }
            }
        }, |server| {
        let reports = topology::Prepared::try_from((
            list::try_config(2).expect("Redis configuration"),
            server.addr(),
        ))
            .expect("Redis topology")
            .run(
                |mut runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    let values = [b"a".as_slice(), b"b".as_slice()];
                    assert!(matches!(runtime.drive(redis.set_ttl::<()>(
                        b"key", b"val", b"PX", NonZero::new(1250).expect("positive TTL")
                    )), Ok(Ok(()))));
                    assert!(matches!(runtime.drive(redis.command::<bool, _>(&[b"SET", b"key", b"val", b"NX"])), Ok(Ok(true))));
                    assert!(matches!(runtime.drive(redis.command::<bool, _>(&[b"SET", b"key", b"val", b"NX"])), Ok(Ok(false))));
                    assert!(matches!(runtime.drive(redis.command::<bool, _>(&[b"EXPIRE", b"key", b"60"])), Ok(Ok(true))));
                    assert!(matches!(runtime.drive({
                        let mut number = ryu::Buffer::new();
                        redis.command::<f64, _>(&[b"INCRBYFLOAT", b"key", format_float(&mut number, 1.25)])
                    }), Ok(Ok(value)) if value == 2.5));
                    assert!(matches!(runtime.drive({
                        let mut first = ryu::Buffer::new();
                        let mut last = ryu::Buffer::new();
                        redis.command::<Groups<'_, '_, '_, 1>, _>(&[
                            b"ZRANGEBYSCORE", b"board",
                            format_float(&mut first, f64::NEG_INFINITY),
                            format_float(&mut last, f64::INFINITY),
                        ])
                    }),
                        Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    assert!(matches!(runtime.drive(redis.command::<Option<Bytes<'_, '_>>, _>(&[b"RPOP", b"list"])), Ok(Ok(None))));
                    assert!(matches!(runtime.drive(redis.range::<Groups<'_, '_, '_, 1>, _>(b"LRANGE", &[], b"list", 0, -1)),
                        Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    assert!(matches!(runtime.drive(redis.command::<Option<f64>, _>(&[b"GEODIST", b"map", b"a", b"b"])), Ok(Ok(None))));
                    assert!(matches!(runtime.drive(redis.command::<Option<f64>, _>(&[b"GEODIST", b"map", b"a", b"b", b"m"])),
                        Ok(Ok(Some(value))) if value == 4.25));
                    let coords = runtime.drive(redis.slices::<Coordinates<'_, '_, '_>, _>(&[b"GEOPOS", b"map"], values))
                        .expect("coordinate operation").ok().expect("coordinate reply");
                    assert!(matches!(runtime.drive(redis.command::<(), _>(&[b"PING"])), Ok(Ok(()))));
                    assert!(matches!(runtime.drive({
                        let mut longitude = ryu::Buffer::new();
                        let mut latitude = ryu::Buffer::new();
                        let mut radius = ryu::Buffer::new();
                        redis.command::<Groups<'_, '_, '_, 1>, _>(&[
                            b"GEOSEARCH", b"map", b"FROMLONLAT",
                            format_float(&mut longitude, 1.25), format_float(&mut latitude, -2.5),
                            b"BYRADIUS", format_float(&mut radius, 3.5), b"km",
                        ])
                    }),
                        Ok(Ok(found)) if found.iter().eq(values.map(|value| [value]))));
                    let usage = Tracker::begin();
                    assert_eq!(coords.len(), 2);
                    assert!(!coords.is_empty());
                    let mut iter = coords.iter();
                    let first = iter.next().expect("first member").expect("known member");
                    assert_eq!((first.longitude, first.latitude), (1.25, -2.5));
                    assert!(matches!(iter.next(), Some(None)));
                    assert!(iter.next().is_none());
                    assert_eq!(usage.finish(), Activity::default());
                    drop(coords);
                    assert!(matches!(runtime.drive(redis.slices::<Coordinates<'_, '_, '_>, _>(&[b"GEOPOS", b"map"], &values[..1])),
                        Ok(Err(reply::Failure::Decode(reply::Decode::ArrayLength {
                            expected: 2, actual: 1,
                        })))));
                    assert!(matches!(runtime.drive(redis.slices::<Coordinates<'_, '_, '_>, _>(&[b"GEOPOS", b"map"], &values[..1])),
                        Ok(Err(reply::Failure::Decode(reply::Decode::Expected {
                            expected: reply::Expectation::ArrayOrNil,
                            actual: reply::Actual::Status(value),
                        }))) if value.as_ref() == b"bad"));
                    let error = runtime.drive(redis.slices::<Coordinates<'_, '_, '_>, _>(&[b"GEOPOS", b"map"], values))
                        .expect("invalid coordinate operation").err().expect("late malformed latitude");
                    assert!(matches!(runtime.drive(redis.command::<Coordinates<'_, '_, '_>, _>(&[b"GEOPOS", b"map"])),
                        Ok(Ok(found)) if found.is_empty() && found.len() == 0 && found.iter().next().is_none()));
                    assert!(matches!(error,
                        reply::Failure::Number(reply::Number::Float {
                            value,
                            cause: reply::Float::Parse {
                                cause: Some(reply::Invalid::Byte { offset: 0, actual: b'x' }),
                                ..
                            },
                        }) if value.as_ref() == b"x.y"));
                    let kind = runtime.drive(redis.command::<Reply<'_, '_, '_>, _>(&[b"TYPE", b"key"]))
                        .expect("TYPE operation").ok().expect("TYPE reply");
                    assert!(matches!(Bytes::try_decode::<true, 0>(kind),
                        Ok(value) if value.as_ref() == b"string"));
                    let kind = runtime.drive(redis.command::<Reply<'_, '_, '_>, _>(&[b"TYPE", b"key"]))
                        .expect("TYPE operation").ok().expect("TYPE reply");
                    assert!(matches!(Bytes::try_decode::<true, 0>(kind),
                        Err(reply::Failure::Decode(reply::Decode::Expected {
                            expected: reply::Expectation::TypeName,
                            actual: reply::Actual::Ok,
                        }))));
                    assert!(matches!(runtime.drive(redis.scan::<Scan<'_, '_, '_>, _>(
                        &[b"SCAN"], 17, Some(b"a*"), NonZero::new(100)
                    )), Ok(Ok(_))));
                    let scan = runtime.drive(redis.scan::<Scan<'_, '_, '_>, _>(
                        &[b"ZSCAN", b"board"], 17, None, NonZero::new(100)
                    )).expect("ZSCAN operation").ok().expect("ZSCAN reply");
                    assert_eq!(scan.cursor(), 23);
                    assert!(scan.keys().iter().eq([
                        [b"a".as_slice()], [b"2.5".as_slice()], [b"b".as_slice()], [b"-1".as_slice()]
                    ]));
                    drop(scan);
                    assert!(matches!(runtime.drive(redis.command::<(), _>(&[b"PING"])), Ok(Ok(()))));
                    let error = runtime.drive(redis.command::<(), _>(&[b"PING"]))
                        .expect("nested error operation").err().expect("nested server error");
                    assert!(matches!(runtime.drive(redis.command::<(), _>(&[b"PING"])), Ok(Ok(()))));
                    assert!(matches!(error, reply::Failure::Server(value)
                        if value.as_ref() == b"ERR first"));
                    let fields = [b"\0".as_slice(), b"".as_slice()];
                    assert!(matches!(runtime.drive(redis.slices::<Bytes<'_, '_>, _>(&[b"XADD", b"key", b"*"], fields)), Ok(Ok(value)) if value.as_ref() == b"1-0"));
                    let field = b"field".as_slice();
                    assert!(matches!(runtime.drive(redis.command::<Bytes<'_, '_>, _>(&[b"XADD", b"key", b"*", field])), Ok(Err(reply::Failure::Server(value)))
                        if value.as_ref() == b"ERR wrong number of arguments for 'xadd' command"));
                    let ids = [String::from("1-0"), String::from("2-0")];
                    assert!(matches!(runtime.drive(redis.items::<u64, _>(&[b"XDEL", b"key"], ids.len(), ids.iter())), Ok(Ok(2))));
                    assert!(matches!(runtime.drive(redis.float::<u64, true>(b"ZADD", b"board", 0.0, b"missing")), Ok(Ok(0))));
                    assert!(matches!(runtime.drive(redis.command::<Option<Bytes<'_, '_>>, _>(&[b"DUMP", b"key"])),
                        Ok(Ok(Some(value))) if value.as_ref() == b"\0\xff"));
                    let user = runtime.drive(redis.command::<Reply<'_, '_, '_>, _>(&[b"ACL", b"GETUSER", b"user"]))
                        .expect("ACL operation").ok().expect("ACL reply");
                    let mut reader = user.reader();
                    assert!(matches!(reader.next_event(), Some(cartel_redis::value::Event::Nil)));
                    assert!(reader.finish().is_ok());
                    let empty = user.decode::<Groups<1>>()
                        .map_err(|failure| failure.kind())
                        .expect("nil bulk array");
                    let (empty, length) = empty.try_exact::<1>().err().expect("empty array width").into_parts();
                    assert_eq!((length.width, length.actual), (1, 0));
                    assert!(empty.is_empty());
                    drop(empty);
                    let rules = [b"on".as_slice(), b">s\0".as_slice()];
                    assert!(matches!(runtime.drive(redis.secret::<(), _>(&[b"ACL", b"SETUSER", b"user"], rules)),
                        Ok(Err(reply::Failure::Server(value)))
                            if value.as_ref() == b"ERR invalid ACL rule"));
                },
                |native| native.expect("native runtime").expect("Redis build").expect("Redis session"),
            );
        reports.events().expect("valid reclaim observations");
        server.finish().expect("Redis peer completion");
        }).expect("Redis peer");
}
