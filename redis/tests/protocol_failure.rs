use cartel_redis::{
    protocol, protocol::parser, protocol::parser::capacity, protocol::parser::storage::Storage,
    value, value::source::Reader as _,
};
use common::{
    protocol::config, protocol::new_codec, protocol::try_with_budget, protocol::with_reply,
    rejected,
};
use o3::buffer::{hold, resident, storage::Shared, storage::range, write::consume::scope};

pub mod common;

#[test]
fn source_reuse() {
    let bytes = b"$10\r\nabcdefghij\r\n";
    let next = b"$1\r\nx\r\n";
    let both = [bytes.as_slice(), next.as_slice()].concat();
    let expected = scope::Error::Range(range::Error::new(0..bytes.len(), both.len()));
    let input = rejected::Cursor::new(Shared::try_copy(&both).expect("input"));
    let store =
        Storage::try_new(capacity::Capacity::try_new(1, 1, 0).expect("capacity")).expect("storage");
    let codec = new_codec(config(32, 1).expect("limits"), &store);
    let mut decoder = codec.decoder(input);
    try_with_budget(0, |budget| {
        assert_eq!(decoder.read(&budget, hold::Policy::share()).err(), Some(expected));
        assert_eq!(decoder.source().as_ref(), both);
        assert!(matches!(decoder.read(&budget, hold::Policy::share()),
            Ok(protocol::Decoded::Retain(hold::Error::Resident(resident::AllocError::Budget(error))))
            if error.into_parts() == (bytes.len().try_into().expect("nonempty"), 0)));
        assert_eq!(decoder.source().as_ref(), next);
    }).expect("first budget");
    try_with_budget(next.len(), |budget| {
        let Ok(protocol::Decoded::Frame(frame, _lane)) =
            decoder.read(&budget, hold::Policy::share())
        else {
            panic!("second frame")
        };
        assert_eq!(frame.value_count().get(), 1);
        let mut reader = frame.reader();
        assert!(matches!(
            reader.next_event(),
            Some(value::Event::Bulk(b"x"))
        ));
        assert!(reader.finish().is_ok());
        assert!(decoder.source().as_ref().is_empty());
    })
    .expect("second budget");
}

#[test]
fn bounds_structure() {
    with_reply(b"*1000000000\r\n", 128, 8, |decoded| {
        assert!(
            matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::ValueCapacity(error)))
                    if error.required().get() == 1_000_000_001 && error.capacity().get() == 8
            ),
            "reply must exceed value capacity"
        );
    })
    .expect("protocol fixture");
}

#[test]
fn bounds_line() {
    with_reply(b"+OK\r\n", 5, 1, |decoded| {
        assert!(matches!(decoded, Ok(protocol::Decoded::Frame(..))));
    })
    .expect("exact frame boundary");
    with_reply(b"+toolong\r\n", 8, 8, |decoded| {
        assert!(
            matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::FrameCapacity(error)))
                    if error.required().get() == 10 && error.capacity().get() == 8
            ),
            "complete oversized line must retain its frame failure"
        );
    })
    .expect("protocol fixture");
}

#[test]
fn bounds_marker() {
    with_reply(b"*1\r\n+", 4, 2, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::FrameCapacity(error)))
                if error.required().get() == 5 && error.capacity().get() == 4
        ));
    })
    .expect("marker beyond frame boundary");
}

#[test]
fn bounds_bulk() {
    with_reply(b"$1000\r\n", 128, 8, |decoded| {
        assert!(
            matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::FrameCapacity(error)))
                    if error.required().get() == 1009 && error.capacity().get() == 128
            ),
            "reply must exceed frame capacity"
        );
    })
    .expect("protocol fixture");
}

#[test]
fn structure_overflow() {
    with_reply(b"*18446744073709551615\r\n", 128, 8, |decoded| {
        assert!(
            matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::ValueCapacity(error)))
                    if error.required().get() == u64::MAX as u128 + 1 && error.capacity().get() == 8
            ),
            "overflowing array must exceed value capacity"
        );
    })
    .expect("protocol fixture");
}

#[test]
fn bulk_overflow() {
    with_reply(b"$18446744073709551615\r\n", 128, 8, |decoded| {
        assert!(
            matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::FrameCapacity(error)))
                    if error.required().get() == u64::MAX as u128 + 25 && error.capacity().get() == 128
            ),
            "overflowing bulk must exceed frame capacity"
        );
    })
    .expect("protocol fixture");
}

#[test]
fn retains_invalid_facts() {
    with_reply(b"?", 8, 1, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                protocol::Error::Marker {
                    offset: 0,
                    actual: b'?',
                }
            )))
        ));
    })
    .expect("protocol fixture");
    with_reply(b":12x\r\n", 16, 1, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                protocol::Error::Number {
                    line: protocol::Line::Integer,
                    cause: protocol::Number::Byte {
                        offset: 3,
                        actual: b'x',
                    },
                }
            )))
        ));
    })
    .expect("protocol fixture");
    with_reply(b":9223372036854775808\r\n", 32, 1, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                protocol::Error::Number {
                    line: protocol::Line::Integer,
                    cause: protocol::Number::Overflow { offset: 19 },
                }
            )))
        ));
    })
    .expect("protocol fixture");
    with_reply(b"$-2\r\n", 16, 1, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                protocol::Error::Length {
                    line: protocol::Line::Bulk,
                    actual: -2,
                }
            )))
        ));
    })
    .expect("protocol fixture");
    for (bytes, offset, expected, actual) in [
        (b"$1\r\nx!\n".as_slice(), 5, b'\r', b'!'),
        (b"$1\r\nx!!".as_slice(), 5, b'\r', b'!'),
        (b"$1\r\nx\r!".as_slice(), 6, b'\n', b'!'),
        (b"+a\n".as_slice(), 2, b'\r', b'\n'),
        (b"-ERR a\r!".as_slice(), 7, b'\n', b'!'),
    ] {
        with_reply(bytes, 16, 1, |decoded| {
            assert!(matches!(
                decoded,
                Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                    protocol::Error::Terminator {
                        offset: found,
                        expected: marker,
                        actual: byte,
                    }
                ))) if found == offset && marker == expected && byte == actual
            ));
        })
        .expect("protocol fixture");
    }

    let nested = b"*1\r\n".repeat(parser::MAX_DEPTH + 1);
    let len = nested.len();
    with_reply(&nested, len, parser::MAX_DEPTH + 2, |decoded| {
        assert!(matches!(
            decoded,
            Ok(protocol::Decoded::Rejected(protocol::Failure::Invalid(
                protocol::Error::Depth {
                    actual,
                    maximum,
                    declared,
                }
            ))) if actual.get() == 65 && maximum.get() == 64 && declared.get() == 1
        ));
    })
    .expect("protocol fixture");
}

#[test]
fn retains_truncated_facts() {
    let bytes = b"$3\r\nx";
    let frame = (Shared::try_copy(bytes)).expect("test operation must succeed");
    let capacity = (capacity::Capacity::try_new(1, 8, 8)).expect("test operation must succeed");
    let store = (Storage::try_new(capacity)).expect("test operation must succeed");
    let limits = config(128, 8).expect("valid codec limits");
    let codec = new_codec(limits, &store);
    let mut decoder = codec.decoder(frame);
    try_with_budget(0, |budget| {
        assert!(matches!(decoder.read(&budget, hold::Policy::share()), Ok(protocol::Decoded::More)));
        assert_eq!(decoder.source().as_slice(), bytes);
        assert!(matches!(decoder.finish(), Some(protocol::Failure::Invalid(protocol::Error::Truncated(
            protocol::Truncated::Bulk { actual, required }))) if actual.get() == 5 && required.get() == 9));
    }).expect("budget");
}

#[test]
fn rejects_unparsed_eof() {
    let capacity = capacity::Capacity::try_new(1, 1, 1).expect("parser capacity");
    let store = Storage::try_new(capacity).expect("parser storage");
    let codec = new_codec(config(4, 1).expect("codec limits"), &store);
    for bytes in [b":1\r\n".as_slice(), b":12\r\n".as_slice()] {
        let mut decoder = codec.decoder(Shared::try_copy(bytes).expect("input"));
        assert!(match (bytes.len(), decoder.finish()) {
            (4, Some(protocol::Failure::Invalid(protocol::Error::Unparsed { actual }))) =>
                actual.get() == 4,
            (5, Some(protocol::Failure::FrameCapacity(error))) =>
                error.required().get() == 5 && error.capacity().get() == 4,
            _ => false,
        });
    }
}

#[test]
fn eof_depth() {
    let input = Shared::try_copy(&b"*1\r\n".repeat(parser::MAX_DEPTH)).expect("input");
    let store = Storage::try_new(
        capacity::Capacity::try_new(1, parser::MAX_DEPTH + 1, 0).expect("capacity"),
    )
    .expect("storage");
    let codec = new_codec(config(512, parser::MAX_DEPTH + 1).expect("limits"), &store);
    let len = input.len();
    let mut decoder = codec.decoder(input);
    try_with_budget(0, |budget| {
        assert!(matches!(decoder.read(&budget, hold::Policy::share()), Ok(protocol::Decoded::More)));
        assert!(matches!(decoder.finish(), Some(protocol::Failure::Invalid(protocol::Error::Truncated(
            protocol::Truncated::Value { offset, depth, remaining })))
            if offset.get() as usize == len && depth.get() as usize == parser::MAX_DEPTH && remaining.get() == 1));
    }).expect("budget");
}
