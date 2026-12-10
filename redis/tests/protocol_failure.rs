use cartel_redis::{protocol, value::reply};
use common::{
    session::held::PING,
    topology::{Prepared, ReplyError},
};
use dope_test::fibers;
use protocol::{Line, Number};

pub mod common;

#[test]
fn retains_invalid_facts() -> Result<(), ReplyError> {
    let mut line = [b'x'; 128];
    line[0] = b'+';
    let mut array = line;
    array[..10].copy_from_slice(b"*2\r\n$116\r\n");
    array[126..].copy_from_slice(b"\r\n");
    let mut stream = array;
    stream[..10].copy_from_slice(b"$?\r\n;116\r\n");
    Prepared::isolated::<false>(
        Prepared::commands(1),
        &[
            (&[], b"*0\r\n", b":12x\r\n"),
            (&[b"PING"], PING, b"*2\r\n$-01\r\n$+2\r\n"),
            (&[b"PING"], PING, b":12\rX\r\n"),
            (&[b"PING"], PING, b"+PO\n"),
            (&[b"PING"], PING, b"-ERR\rX"),
            (&[b"PING"], PING, b":-\r\n"),
            (&[b"PING"], PING, b":?\r\n"),
            (&[b"PING"], PING, b":\r\n"),
            (&[b"PING"], PING, b"$-9223372036854775809x\r\n"),
            (&[b"PING"], PING, b"*-9223372036854775808\r\n"),
            (&[b"PING"], PING, b"$1000\r\n"),
            (&[b"PING"], PING, b"%9223372036854775808\r\n"),
            (&[b"PING"], PING, b"*2\r\n:0\r\n|18446744073709551615\r\n"),
            (&[b"PING"], PING, b"%?\r\n+k\r\n.\r\n"),
            (&[b"PING"], PING, b"$?\r\n;2\r\nab\rX"),
            (&[b"PING"], PING, b"*?\r\n:1\r\n.\r\n"),
            (&[b"PING"], PING, b"~?\r\n.\r\n"),
            (&[b"PING"], PING, b";2\r\nab\r\n"),
            (&[b"PING"], PING, b".\r\n"),
            (&[b"PING"], PING, b"*1\r\n.\r\n"),
            (&[b"PING"], PING, &line),
            (&[b"PING"], PING, &array),
            (&[b"PING"], PING, &stream),
            (
                &[b"PING", b"x"],
                b"*2\r\n$4\r\nPING\r\n$1\r\nx\r\n",
                b"*1000000000\r\n",
            ),
        ],
        |(args, _, bytes), node| {
            node.try_run(|runtime, redis, _| {
            let result = fibers::TEST.try_run(runtime, redis.cmd::<()>(args));
            assert!(
                matches!(&result, Ok(Err(reply::Failure::Control(cause))) if match cause {
                    cartel_redis::Error::Protocol(protocol::Error::Number { line, cause }) =>
                        matches!((bytes, line, cause),
                            (b":12x\r\n", Line::Integer, Number::Byte { offset: 3, actual: b'x' })
                            | (b":12\rX\r\n", Line::Integer, Number::Byte { offset: 3, actual: b'\r' })
                            | (b"*2\r\n$-01\r\n$+2\r\n", Line::Bulk, Number::Byte { offset: 11, actual: b'+' })
                            | (b":-\r\n", Line::Integer, Number::Missing { offset: 2 })
                            | (b":?\r\n", Line::Integer, Number::Byte { offset: 1, actual: b'?' })
                            | (b":\r\n", Line::Integer, Number::Empty { offset: 1 })
                            | (b"$-9223372036854775809x\r\n", Line::Bulk, Number::Overflow { offset: 20 })
                            | (b"$?\r\n;2\r\nab\rX", Line::Bulk, Number::Byte { offset: 1, actual: b'?' })
                            | (b"%?\r\n+k\r\n.\r\n", Line::Map, Number::Byte { offset: 1, actual: b'?' })
                            | (b"*?\r\n:1\r\n.\r\n", Line::Array, Number::Byte { offset: 1, actual: b'?' })
                            | (b"~?\r\n.\r\n", Line::Set, Number::Byte { offset: 1, actual: b'?' }))
                            || (bytes == stream && matches!(
                                (line, cause),
                                (Line::Bulk, Number::Byte { offset: 1, actual: b'?' })
                            )),
                    cartel_redis::Error::Protocol(protocol::Error::Length { line: Line::Array, actual: i64::MIN }) =>
                        bytes == b"*-9223372036854775808\r\n",
                    cartel_redis::Error::Protocol(protocol::Error::Terminator { offset, expected, actual }) =>
                        matches!((bytes, offset, expected, actual),
                            (b"+PO\n", 3, b'\r', b'\n') | (b"-ERR\rX", 5, b'\n', b'X')),
                    cartel_redis::Error::Protocol(protocol::Error::Marker { offset, actual }) =>
                        matches!((bytes, offset, actual),
                            (b";2\r\nab\r\n", 0, b';') | (b".\r\n", 0, b'.') | (b"*1\r\n.\r\n", 4, b'.')),
                    cartel_redis::Error::ResponseFrameCapacity(error) => error.capacity().get() == 128
                        && match error.required().get() {
                            1009 => bytes == b"$1000\r\n",
                            129 => [line, array].iter().any(|frame| bytes == frame),
                            _ => false,
                        },
                    cartel_redis::Error::ResponseValueCapacity(error) => error.capacity().get() == 8
                        && match bytes {
                            b"*1000000000\r\n" => error.required().get() == 1_000_000_001,
                            b"%9223372036854775808\r\n" => error.required().get() == (1u128 << 64) + 1,
                            b"*2\r\n:0\r\n|18446744073709551615\r\n" => error.required().get() == (1u128 << 65) + 2,
                            _ => false,
                        },
                    _ => false,
                }),
                "{result:?}"
            );
        })
        },
    )
}
