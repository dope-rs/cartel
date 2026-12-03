use cartel_redis::value::list::Scan;

use cartel_redis::value::reply;
use common::{
    command::{list, unsigned},
    topology,
};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn unsigned_domain() {
    TcpScript::with(|socket| {
            for (request, reply) in unsigned::SCRIPT {
                let mut received = vec![0; request.len()];
                socket.read_exact(&mut received).expect("Redis request");
                assert_eq!(received, request);
                socket.write_all(reply).expect("Redis response");
            }
        }, |server| {
        let reports = topology::Prepared::try_from((
            list::try_config(1).expect("Redis configuration"),
            server.addr(),
        ))
            .expect("Redis topology")
            .run(
                |mut runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(redis.scan::<Scan<'_, '_, '_>, _>(&[b"SCAN"], 0, None, None)),
                        Ok(Ok(scan)) if scan.cursor() == u64::MAX && scan.keys().is_empty()
                    ));
                    assert!(matches!(
                        runtime.drive(redis.scan::<Scan<'_, '_, '_>, _>(&[b"SCAN"], 0, None, None)),
                        Ok(Err(reply::Failure::Decode(reply::Decode::NegativeCursor(-1))))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<u64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Ok(u64::MAX))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<Option<u64>>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Ok(Some(u64::MAX)))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<u64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Err(reply::Failure::Number(reply::Number::Integer {
                            value,
                            cause: reply::Invalid::Overflow { offset: 19 },
                        }))) if value.as_ref() == b"18446744073709551616"
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<Option<u64>>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Err(reply::Failure::Decode(reply::Decode::NegativeInteger(-1))))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<i64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Ok(i64::MIN))
                    ));
                    for by in [i64::MIN, i64::MAX] {
                        assert!(matches!(
                            runtime.drive({
                                let mut number = core::fmt::NumBuffer::new();
                                redis.command::<i64, _>(&[b"INCRBY", b"key", by.format_into(&mut number).as_bytes()])
                            }),
                            Ok(Ok(value)) if value == by
                        ));
                    }
                    assert!(matches!(
                        runtime.drive(redis.scan::<Scan<'_, '_, '_>, _>(&[b"SCAN"], u64::MAX, None, None)),
                        Ok(Ok(scan)) if scan.cursor() == 0 && scan.keys().is_empty()
                    ));
                },
                |native| native.expect("native runtime").expect("Redis build").expect("Redis session"),
            );
        reports.events().expect("valid reclaim observations");
        server.finish().expect("Redis peer completion");
        }).expect("Redis peer");
}
