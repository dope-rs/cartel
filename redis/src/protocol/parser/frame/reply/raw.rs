use crate::{
    protocol::parser::{
        self,
        frame::{self, Array, Reply},
    },
    value::{self, reply},
};
use o3::buffer::{resident, storage::Shared};
use std::ptr;

/// The field must be this reply's entire selected byte payload.
pub(super) unsafe fn bytes<'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
    field: *const Shared<resident::State<'region>>,
) -> value::Bytes<'arena, 'region> {
    let (frame, keep) = unsafe { frame::raw::take(wire.0, field) };
    value::Bytes::new(frame, keep.into_parts().0)
}

pub(in crate::protocol::parser::frame) fn actual<'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
    expected: reply::Expectation,
) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
    // SAFETY: each pointer selects the whole owning payload of this exact node.
    let scalar = match wire.0.get() {
        value::Event::Nil => reply::Actual::Nil,
        value::Event::Ok => reply::Actual::Ok,
        value::Event::Integer(n) => reply::Actual::Integer(*n),
        value::Event::Status(frame) => {
            let field = ptr::from_ref(frame);
            return reply::Actual::Status(unsafe { bytes(wire, field) }).expected(expected);
        }
        value::Event::Bulk(frame) => {
            let field = ptr::from_ref(frame);
            return reply::Actual::Bulk(unsafe { bytes(wire, field) }).expected(expected);
        }
        value::Event::Error(frame) => {
            let field = ptr::from_ref(frame);
            return reply::Failure::Server(unsafe { bytes(wire, field) });
        }
        value::Event::Array(array) => {
            let field = ptr::from_ref(array);
            let (Array { frame, nodes, len }, keep) = unsafe { frame::raw::take(wire.0, field) };
            let (credit, _) = keep.into_parts();
            drop(frame);
            drop(nodes);
            drop(credit);
            return reply::Actual::Array { len: len as usize }.expected(expected);
        }
    };
    // SAFETY: Nil, Ok and the copied integer carry no owning fields.
    let (credit, _) = unsafe { wire.0.recycle() }.into_parts();
    drop(credit);
    scalar.expected(expected)
}

pub(super) fn first(pair: &super::Pair<'_, '_, '_>) -> parser::Node {
    let array = pair.0.get();
    // SAFETY: the exact two-child array owns this first key.
    let first = unsafe { array.nodes.cursor().next.assume_init() };
    array.nodes.read(first)
}

pub(super) fn text<'arena, 'region, const TYPE_NAME: bool, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
) -> Result<
    value::Bytes<'arena, 'region>,
    reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
> {
    let frame = match wire.0.get() {
        value::Event::Bulk(frame) => frame,
        value::Event::Status(frame) if TYPE_NAME => frame,
        _ => {
            let expected = if TYPE_NAME {
                reply::Expectation::TypeName
            } else {
                reply::Expectation::Bulk
            };
            return Err(actual(wire, expected));
        }
    };
    let field = ptr::from_ref(frame);
    // SAFETY: the matched variant owns this entire byte field.
    Ok(unsafe { bytes(wire, field) })
}

pub(super) fn discard<'arena, 'region, const ID: u8>(
    wire: Reply<'_, 'arena, 'region, ID>,
) -> Result<(), value::Bytes<'arena, 'region>> {
    match wire.0.get() {
        value::Event::Error(frame) => {
            let field = ptr::from_ref(frame);
            // SAFETY: the matched error owns this entire byte field.
            Err(unsafe { bytes(wire, field) })
        }
        value::Event::Array(array) => {
            let mut cursor = array.nodes.cursor();
            while let Some(value) = array.nodes.event(&mut cursor) {
                if let parser::Kind::Error(span) = value {
                    let field = ptr::from_ref(array);
                    // SAFETY: the first error span belongs to the matched Array.
                    let (array, keep) = unsafe { frame::raw::take(wire.0, field) };
                    return Err(frame::take(array, keep, span));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
