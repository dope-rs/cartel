use crate::{
    protocol::parser::frame::{self, Array, Reply},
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
    let actual = 'selected: {
        // SAFETY: each pointer selects the whole owning payload of this exact node.
        let scalar = match wire.0.get() {
            value::Event::Nil => reply::Actual::Nil,
            value::Event::Ok => reply::Actual::Ok,
            value::Event::Integer(n) => reply::Actual::Integer(*n),
            value::Event::Status(frame) => {
                let field = ptr::from_ref(frame);
                break 'selected reply::Actual::Status(unsafe { bytes(wire, field) });
            }
            value::Event::Bulk(frame) => {
                let field = ptr::from_ref(frame);
                break 'selected reply::Actual::Bulk(unsafe { bytes(wire, field) });
            }
            value::Event::Error(frame) => {
                let field = ptr::from_ref(frame);
                return reply::Failure::Server(unsafe { bytes(wire, field) });
            }
            value::Event::Array(array) => {
                let field = ptr::from_ref(array);
                let (Array { frame, nodes, len }, keep) =
                    unsafe { frame::raw::take(wire.0, field) };
                let (credit, _) = keep.into_parts();
                drop(frame);
                drop(nodes);
                drop(credit);
                break 'selected reply::Actual::Array { len: len as usize };
            }
        };
        // SAFETY: Nil, Ok and the copied integer carry no owning fields.
        let (credit, _) = unsafe { wire.0.recycle() }.into_parts();
        drop(credit);
        scalar
    };
    reply::Decode::Expected { expected, actual }.into()
}
