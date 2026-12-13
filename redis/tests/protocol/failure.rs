use crate::common::Probe as _;
use crate::common::{
    session::{CAPACITIES, held::PING},
    topology::{Prepared, ReplyError},
};
use cartel_redis::{Error::Protocol, protocol, value::reply};
use dope_test::turn;
use protocol::{Line, Number};

#[test]
fn retains_invalid_facts() -> Result<(), ReplyError> {
    use cartel_redis::Error::{ResponseFrameCapacity, ResponseValueCapacity};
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
            let result = turn::TEST.try_run(runtime, redis.slices::<(), false, _>(&[], args));
            assert!(
                matches!(&result, Ok(Err(reply::Failure::Control(cause))) if match cause {
                    Protocol(protocol::Error::Number { line, cause }) =>
                        matches!((bytes, line, cause),
                            (b":12x\r\n", Line::Integer, Number::Byte { offset: 3, actual: b'x' })
                            | (b":12\rX\r\n", Line::Integer, Number::Byte { offset: 3, actual: b'\r' })
                            | (b"*2\r\n$-01\r\n$+2\r\n", Line::Bulk, Number::Byte { offset: 11, actual: b'+' })
                            | (b":-\r\n", Line::Integer, Number::Missing { offset: 2 })
                            | (b":?\r\n", Line::Integer, Number::Byte { offset: 1, actual: b'?' })
                            | (b":\r\n", Line::Integer, Number::Empty { offset: 1 })
                            | (b"$-9223372036854775809x\r\n", Line::Bulk, Number::Overflow { offset: 20 })
                            | ([b'$', b'?', b'\r', b'\n', b';', ..], Line::Bulk, Number::Byte { offset: 1, actual: b'?' })
                            | (b"%?\r\n+k\r\n.\r\n", Line::Map, Number::Byte { offset: 1, actual: b'?' })
                            | (b"*?\r\n:1\r\n.\r\n", Line::Array, Number::Byte { offset: 1, actual: b'?' })
                            | (b"~?\r\n.\r\n", Line::Set, Number::Byte { offset: 1, actual: b'?' })),
                    Protocol(protocol::Error::Length { line: Line::Array, actual: i64::MIN }) =>
                        bytes == b"*-9223372036854775808\r\n",
                    Protocol(protocol::Error::Terminator { offset, expected, actual }) =>
                        matches!((bytes, offset, expected, actual),
                            (b"+PO\n", 3, b'\r', b'\n') | (b"-ERR\rX", 5, b'\n', b'X')),
                    Protocol(protocol::Error::Marker { offset, actual }) =>
                        matches!((bytes, offset, actual),
                            (b";2\r\nab\r\n", 0, b';') | (b".\r\n", 0, b'.') | (b"*1\r\n.\r\n", 4, b'.')),
                    ResponseFrameCapacity(error) => error.capacity().get() == 128
                        && match error.required().get() {
                            1009 => bytes == b"$1000\r\n",
                            129 => bytes == line || bytes == array,
                            _ => false,
                        },
                    ResponseValueCapacity(error) => error.capacity().get() == 8
                        && match bytes {
                            b"*1000000000\r\n" => error.required().get() == 1_000_000_001,
                            b"%9223372036854775808\r\n" => error.required().get() == (1u128 << 64) + 1,
                            b"*2\r\n:0\r\n|18446744073709551615\r\n" => error.required().get() == (1u128 << 65) + 2,
                            _ => false,
                        },
                    _ => false,
                }),
                "{:?}",
                result.as_ref().map(|reply| reply.as_ref().map_err(reply::Failure::diagnostic))
            );
        })
        },
    )
}

#[test]
fn resumes_lines_after_push() -> Result<(), ReplyError> {
    use cartel_redis::client::settings::{Builder, Capacities};
    use cartel_redis::value::Text;
    use reply::Failure::Control;

    const PUSH: usize = 64 * 1024 + 1;
    const LINE: usize = 128 * 1024 + 1;
    let [valid, mismatch, partial] =
        [(b'+', b"\r\n"), (b'+', b"\rX"), (b':', b"12")].map(|(marker, tail)| {
            let mut wire = vec![b'0'; PUSH + LINE];
            wire[..5].copy_from_slice(b">1\r\n+");
            wire[PUSH - 2..=PUSH].copy_from_slice(&[b'\r', b'\n', marker]);
            wire[PUSH + LINE - 2..].copy_from_slice(tail);
            wire
        });
    Prepared::isolated::<true>(
        Builder::new(Capacities {
            response_bytes: LINE + 1,
            response_frame_bytes: LINE + 1,
            ..CAPACITIES
        }),
        &[
            (&[b"PING"], PING, &valid),
            (&[b"PING"], PING, &mismatch),
            (&[b"PING"], PING, &partial),
        ],
        |(args, _, bytes), node| {
            node.try_run(|runtime, redis, _| {
                let result = turn::TEST
                    .try_run(runtime, redis.slices::<Text<true>, false, _>(&[], args))
                    .expect("drive");
                assert!(match (bytes[PUSH + LINE - 1], result) {
                    (b'\n', Ok(text)) => text.as_ref() == &bytes[PUSH + 1..PUSH + LINE - 2],
                    (
                        b'X',
                        Err(Control(Protocol(protocol::Error::Terminator {
                            offset,
                            expected,
                            actual,
                        }))),
                    ) => (offset as usize, expected, actual) == (LINE - 1, b'\n', b'X'),
                    (
                        b'2',
                        Err(Control(Protocol(protocol::Error::Truncated(
                            protocol::Truncated::Line {
                                kind: Line::Integer,
                                start,
                                actual,
                            },
                        )))),
                    ) => start.get() == 1 && actual.get() as usize == LINE,
                    _ => false,
                });
            })
        },
    )
}
