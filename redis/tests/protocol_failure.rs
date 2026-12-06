use cartel_redis::{protocol, value::reply};
use common::{session::held::PING, topology};
use dope_test::{
    fibers,
    harness::{GUARD, peer, peer::AcceptScript},
};
use protocol::{Line, Number};

pub mod common;

#[test]
fn retains_invalid_facts() {
    let ping = b"PING".as_slice();
    for (args, wire, bytes) in [
        ([].as_slice(), b"*0\r\n".as_slice(), b":12x\r\n".as_slice()),
        ([ping].as_slice(), PING, b"*2\r\n$-01\r\n$+2\r\n".as_slice()),
        ([ping].as_slice(), PING, b":-\r\n".as_slice()),
        ([ping].as_slice(), PING, b":\r\n".as_slice()),
        (
            [ping].as_slice(),
            PING,
            b"$-9223372036854775809x\r\n".as_slice(),
        ),
        (
            [ping].as_slice(),
            PING,
            b"*-9223372036854775808\r\n".as_slice(),
        ),
        ([ping].as_slice(), PING, b"$1000\r\n".as_slice()),
        (
            [ping, b"x"].as_slice(),
            b"*2\r\n$4\r\nPING\r\n$1\r\nx\r\n",
            b"*1000000000\r\n".as_slice(),
        ),
    ] {
        AcceptScript::with(
            move |peer| {
                let socket = peer.accept()?;
                socket.read_wait(Some(GUARD))?;
                let mut request = vec![0; wire.len()];
                socket.read_exact(&mut request)?;
                assert_eq!(request, wire);
                socket.write_all(bytes)?;
                assert_eq!(socket.read(&mut request[..1])?, 0);
                Ok::<_, peer::Error>(())
            },
            |server| {
                let reports = topology::Prepared::try_commands(1, server.addr())
                    .expect("Redis topology")
                    .run(|runtime| {
                        let redis = runtime.root_client();
                        let result = fibers::TEST
                            .try_run(runtime, redis.cmd::<()>(args))
                            .expect("drive rejected response");
                        assert!(matches!(result, Err(reply::Failure::Control(cause)) if match cause {
                            cartel_redis::Error::Protocol(protocol::Error::Number { line, cause }) => {
                                matches!((bytes, line, cause),
                                    (b":12x\r\n", Line::Integer, Number::Byte { offset: 3, actual: b'x' })
                                    | (b"*2\r\n$-01\r\n$+2\r\n", Line::Bulk, Number::Byte { offset: 11, actual: b'+' })
                                    | (b":-\r\n", Line::Integer, Number::Missing { offset: 2 })
                                    | (b":\r\n", Line::Integer, Number::Empty { offset: 1 })
                                    | (b"$-9223372036854775809x\r\n", Line::Bulk, Number::Overflow { offset: 20 }))
                            }
                            cartel_redis::Error::Protocol(protocol::Error::Length { line: Line::Array, actual: i64::MIN }) =>
                                bytes == b"*-9223372036854775808\r\n",
                            cartel_redis::Error::ResponseFrameCapacity(error) => bytes == b"$1000\r\n"
                                && error.required().get() == 1009 && error.capacity().get() == 128,
                            cartel_redis::Error::ResponseValueCapacity(error) => bytes == b"*1000000000\r\n"
                                && error.required().get() == 1_000_000_001 && error.capacity().get() == 8,
                            _ => false,
                        }));
                    });
                reports.assert_empty();
                assert!(
                    matches!(server.finish(), Ok(Ok(()))),
                    "Redis peer completion"
                );
            },
        )
        .expect("spawn Redis peer");
    }
}
