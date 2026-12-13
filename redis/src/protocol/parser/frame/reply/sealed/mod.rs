use crate::{
    protocol::{
        Line,
        parser::{
            self,
            frame::{self, Reply},
        },
    },
    value::{self, reply},
};

pub(in crate::protocol::parser::frame) fn mismatch<'a, 'd: 'a, const ID: u8>(
    event: crate::Stored<'_, 'd>,
    held: frame::Held<'a, 'd>,
    expected: reply::Expectation,
) -> crate::ReplyFailure<'a, 'd, ID> {
    let bytes = |frame, held: frame::Held<'a, 'd>| crate::Bytes::new(frame, held.bytes);
    match event {
        value::Event::Nil => reply::Actual::Nil,
        value::Event::Ok => reply::Actual::Ok,
        value::Event::Integer(n) => reply::Actual::Integer(n),
        value::Event::Boolean(value) => reply::Actual::Boolean(value),
        value::Event::Double(value) => reply::Actual::Double(value),
        value::Event::Status(frame) => reply::Actual::Status(bytes(frame, held)),
        value::Event::Bulk(frame) => reply::Actual::Bulk(bytes(frame, held)),
        value::Event::Error(frame) => return reply::Failure::Server(bytes(frame, held)),
        value::Event::BigNumber(frame) => reply::Actual::BigNumber(bytes(frame, held)),
        value::Event::Verbatim(frame) => reply::Actual::Verbatim(bytes(frame, held)),
        value::Event::Array(array) => reply::Actual::Array { len: array.len() },
        value::Event::Map(array) => aggregate(Line::Map, &array),
        value::Event::Set(array) => aggregate(Line::Set, &array),
        value::Event::Attribute(array) => aggregate(Line::Attribute, &array),
    }
    .expected(expected)
}

fn aggregate<B>(line: Line, array: &frame::Array<'_, '_>) -> reply::Actual<B> {
    reply::Actual::Aggregate {
        line,
        len: array.len(),
    }
}

/// An error reply is reported as its server error whatever was expected.
pub(in crate::protocol::parser::frame) fn actual<'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
    expected: reply::Expectation,
) -> crate::ReplyFailure<'arena, 'region, ID> {
    let (event, held) = wire.0.into_parts();
    mismatch(event, held, expected)
}

fn verbatim(frame: frame::Data<'_>) -> frame::Data<'_> {
    let end = frame.len();
    let Ok(content) = frame.project(4..end) else {
        unreachable!("verbatim")
    };
    content
}

pub(super) fn text<'a, 'd, const ID: u8, const STATUS: bool, const OK: bool, R>(
    wire: Reply<'_, 'a, 'd, ID>,
    expected: reply::Expectation,
) -> Result<R, crate::ReplyFailure<'a, 'd, ID>>
where
    R: reply::Output<crate::Bytes<'a, 'd>>,
{
    let (event, held) = wire.0.into_parts();
    let frame = match event {
        value::Event::Bulk(frame) => frame,
        value::Event::Status(frame) if STATUS => frame,
        value::Event::Verbatim(frame) if !STATUS => verbatim(frame),
        value::Event::Nil if let Some(nil) = R::NIL => return Ok(nil),
        value::Event::Ok if OK => {
            return Ok(R::from(crate::Bytes::new(b"OK".as_slice().into(), None)));
        }
        event => return Err(mismatch(event, held, expected)),
    };
    Ok(R::from(crate::Bytes::new(frame, held.bytes)))
}

fn discard<'arena, 'region, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
) -> Result<(), crate::Bytes<'arena, 'region>> {
    let (event, held) = wire.0.into_parts();
    match event {
        value::Event::Error(frame) => Err(crate::Bytes::new(frame, held.bytes)),
        value::Event::Array(array)
        | value::Event::Map(array)
        | value::Event::Set(array)
        | value::Event::Attribute(array) => {
            let mut reader = array.reader();
            while let Some(node) = reader.node() {
                if matches!(node.tag(), parser::storage::sealed::Tag::Error) {
                    return Err(frame::take(
                        array.nodes.into_parts().1,
                        held,
                        parser::Span(node.payload()),
                    ));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(in crate::protocol::parser::frame) mod items;
mod tryfrom;
