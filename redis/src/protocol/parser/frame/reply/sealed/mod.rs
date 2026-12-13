use crate::{
    protocol::parser::{
        self,
        frame::{self, Payload as _, Reply, mismatch},
    },
    value::{self, reply},
};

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
    Ok(held.bytes(frame))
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
