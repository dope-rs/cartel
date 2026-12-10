use crate::{
    protocol::{
        Line,
        parser::{
            self,
            frame::{self, Reply, groups::fault::Payload as _},
        },
    },
    value::{self, reply},
};
use cartel_core::reply::retain;
use o3::buffer;
use std::{num::NonZero, ptr::NonNull};

/// The server error of an error reply, or the observed shape of any other.
fn observe<'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
) -> Result<reply::Actual<crate::Bytes<'arena, 'region>>, crate::Bytes<'arena, 'region>> {
    let (event, held) = wire.0.into_parts();
    let bytes =
        |frame, held: retain::Held<'arena, 'region>| crate::Bytes::new(frame, held.into_parts().0);
    let scalar = match event {
        value::Event::Nil => reply::Actual::Nil,
        value::Event::Ok => reply::Actual::Ok,
        value::Event::Integer(n) => reply::Actual::Integer(n),
        value::Event::Boolean(value) => reply::Actual::Boolean(value),
        value::Event::Double(value) => reply::Actual::Double(value),
        value::Event::Status(frame) => return Ok(reply::Actual::Status(bytes(frame, held))),
        value::Event::Bulk(frame) => return Ok(reply::Actual::Bulk(bytes(frame, held))),
        value::Event::Error(frame) => return Err(bytes(frame, held)),
        value::Event::BigNumber(frame) => return Ok(reply::Actual::BigNumber(bytes(frame, held))),
        value::Event::Verbatim(frame) => return Ok(reply::Actual::Verbatim(bytes(frame, held))),
        value::Event::Array(array) => return Ok(reply::Actual::Array { len: array.len() }),
        value::Event::Map(array) => return Ok(aggregate(Line::Map, &array)),
        value::Event::Set(array) => return Ok(aggregate(Line::Set, &array)),
        value::Event::Attribute(array) => return Ok(aggregate(Line::Attribute, &array)),
    };
    let (credit, _) = held.into_parts();
    drop(credit);
    Ok(scalar)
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
    match observe(wire) {
        Ok(actual) => actual.expected(expected),
        Err(error) => reply::Failure::Server(error),
    }
}

pub(super) fn text<'a, 'd, const ID: u8, const STATUS: bool, const OK: bool, R>(
    wire: Reply<'_, 'a, 'd, ID>,
    expected: reply::Expectation,
) -> Result<R, crate::ReplyFailure<'a, 'd, ID>>
where
    R: reply::Output<crate::Bytes<'a, 'd>>,
{
    let frame = match wire.0.get() {
        value::Event::Bulk(frame) => frame,
        value::Event::Status(frame) if STATUS => frame,
        value::Event::Verbatim(frame) if !STATUS => {
            // SAFETY: this field owns the entire verbatim payload, including its format.
            let bytes: crate::Bytes<'a, 'd> =
                unsafe { frame::raw::Batch::select(NonNull::from(frame), wire.0) }.into();
            let value = match NonZero::new(bytes.len() as u32 - 4) {
                // SAFETY: the parser admitted the four prefix bytes within this field.
                Some(len) => crate::Bytes::project(unsafe {
                    buffer::raw::Input::from_parts(bytes, (4, len))
                }),
                None => crate::Bytes::default(),
            };
            return Ok(R::from(value));
        }
        other => {
            let output = match other {
                value::Event::Nil if let Some(nil) = R::NIL => nil,
                value::Event::Ok if OK => R::from(crate::Bytes::new(b"OK".as_slice().into(), None)),
                _ => return Err(actual(wire, expected)),
            };
            // SAFETY: Nil and Ok carry no owning fields.
            drop(unsafe { wire.0.recycle() });
            return Ok(output);
        }
    };
    // SAFETY: the matched variant owns this entire byte field.
    Ok(R::from(
        unsafe { frame::raw::Batch::select(NonNull::from(frame), wire.0) }.into(),
    ))
}

fn discard<'arena, 'region, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
) -> Result<(), crate::Bytes<'arena, 'region>> {
    match wire.0.get() {
        value::Event::Error(_) => observe(wire).map(drop),
        value::Event::Array(array)
        | value::Event::Map(array)
        | value::Event::Set(array)
        | value::Event::Attribute(array) => {
            let mut cursor = array.nodes.cursor(array.count);
            while let Some(node) = array.nodes.pop(&mut cursor) {
                if matches!(node.tag(), parser::storage::sealed::Tag::Error) {
                    // SAFETY: the first error span belongs to the matched Array.
                    let value = unsafe { frame::raw::Batch::select(NonNull::from(array), wire.0) };
                    return Err(value.bytes(parser::Span(node.payload())));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(in crate::protocol::parser::frame) mod items;
mod tryfrom;
