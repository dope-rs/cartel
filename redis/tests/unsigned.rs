use cartel_redis::value::reply;
use common::{command::unsigned, session::held::Socket as _, topology};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn unsigned_domain() {
    TcpScript::with(
        |socket| {
            for (request, reply) in unsigned::SCRIPT {
                socket
                    .exchange(&mut vec![0; request.len()], request, reply)
                    .expect("Redis command");
            }
        },
        |server| {
            let reports = topology::Prepared::try_commands(1, server.addr())
                .expect("Redis topology")
                .run(|runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(redis.scan_keys(0, None, None)),
                        Ok(Ok(scan)) if scan.cursor() == u64::MAX && scan.keys().is_empty()
                    ));
                    assert!(matches!(
                        runtime.drive(redis.scan_keys(0, None, None)),
                        Ok(Err(reply::Failure::Decode(reply::Decode::NegativeCursor(
                            -1
                        ))))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<u64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Ok(u64::MAX))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<Option<u64>>(&(
                            b"0",
                            &[] as &[&[u8]],
                            &[] as &[&[u8]]
                        ))),
                        Ok(Ok(Some(u64::MAX)))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<u64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Err(reply::Failure::Number(reply::Number::Integer {
                            value,
                            cause: reply::Invalid::Overflow { offset: 19 },
                        }))) if value.as_ref() == b"18446744073709551616x"
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<Option<u64>>(&(
                            b"0",
                            &[] as &[&[u8]],
                            &[] as &[&[u8]]
                        ))),
                        Ok(Err(reply::Failure::Decode(reply::Decode::NegativeInteger(
                            -1
                        ))))
                    ));
                    assert!(matches!(
                        runtime.drive(redis.eval::<i64>(&(b"0", &[] as &[&[u8]], &[] as &[&[u8]]))),
                        Ok(Ok(i64::MIN))
                    ));
                    for by in [i64::MIN, i64::MAX] {
                        assert!(matches!(
                            runtime.drive(redis.incr_by(b"key", by)),
                            Ok(Ok(value)) if value == by
                        ));
                    }
                    assert!(matches!(
                        runtime.drive(redis.scan_keys(u64::MAX, None, None)),
                        Ok(Ok(scan)) if scan.cursor() == 0 && scan.keys().is_empty()
                    ));
                });
            reports.events().expect("valid reclaim observations");
            server.finish().expect("Redis peer completion");
        },
    )
    .expect("Redis peer");
}
