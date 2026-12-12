use crate::{
    Bytes, ReplyFailure, Value,
    protocol::parser::{
        Cursor, Key, Kind, Occupied, Span, Tape,
        frame::{
            self, Groups, Reply, Response, groups,
            groups::fault::Fault,
            members,
            reply::sealed::{actual, discard, text},
        },
        storage::{Coordinate, Region},
    },
    value::{
        self, Event,
        list::{self, coords},
        numeric::Numeric,
        reply::{self, Expectation, Failure::Server, Output},
    },
};
use cartel_core::reply::retain;
use o3::{
    alloc::array,
    buffer::{
        self, resident,
        storage::{AllocError, Shared},
    },
    mem::Rejected,
};
use std::{num::NonZero, ops, ptr::NonNull};

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for Response<'s, 'a, 'd, ID> {
    type Error = ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        if let Event::Error(_) = wire.0.get() {
            return Err(actual(wire, Expectation::Status));
        }
        Ok(Self(wire))
    }
}

fn decode<const W: usize, D: members::Decode<W>>(
    array: &frame::Array<'_, '_>,
) -> Result<D::Value, Fault> {
    array.nodes.first().map_or(D::EMPTY, |first| {
        // SAFETY: a published aggregate's first child proves its root has positive arity.
        let len = unsafe { NonZero::new_unchecked(array.len) }.get();
        D::read(&mut members::Members::<false>::new(array, first, len), len)
    })
}

impl<'s, 'a, 'd: 'a, const W: usize, const ID: u8, K: groups::Shape<W>>
    TryFrom<Reply<'s, 'a, 'd, ID>> for Groups<'s, 'a, 'd, W, K>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (source, cursor) = match wire.value() {
            Event::Array(array) | Event::Map(array) | Event::Set(array) => {
                let source = NonNull::from(array);
                let cursor = match decode::<W, K>(array) {
                    Ok(cursor) => cursor,
                    // SAFETY: this pointer is the complete array of the original wire node.
                    Err(fault) => {
                        return Err(
                            fault.project(unsafe { frame::raw::Batch::select(source, wire.0) })
                        );
                    }
                };
                (source, cursor)
            }
            Event::Nil => (NonNull::dangling(), Cursor::empty()),
            _ => return Err(actual(wire, Expectation::Array)),
        };
        Ok(Self {
            owner: Ok(wire.0),
            source,
            cursor,
        })
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>>
    for coords::Coordinates<'s, 'a, 'd>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (nodes, keep, cursor) = match wire.value() {
            Event::Array(array) => {
                let cursor = decode::<2, Coordinate>(array);
                // SAFETY: this node owns the whole array that supplied the cursor.
                let owner = unsafe { frame::raw::Batch::select(NonNull::from(array), wire.0) };
                let cursor = match cursor {
                    Ok(cursor) => cursor,
                    Err(fault) => return Err(fault.project(owner)),
                };
                let (array, keep) = owner.into_parts();
                (array.nodes, keep, cursor)
            }
            Event::Nil => {
                // SAFETY: Nil owns no payload. Its retained credits remain live.
                (Tape::empty(), unsafe { wire.0.recycle() }, Cursor::empty())
            }
            _ => return Err(actual(wire, Expectation::Array)),
        };
        Ok(Self {
            coordinates: Region { nodes, cursor },
            _values: keep.into_parts().1,
        })
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for () {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        discard(wire).map_err(Server)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for i64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for u64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for f64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, N: Numeric, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<N>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number::<ID, N, Self>(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for bool {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value != 0,
            value::Event::Boolean(value) => *value,
            value::Event::Ok => true,
            value::Event::Nil => false,
            _ => return Err(actual(wire, reply::Expectation::Boolean)),
        };
        // SAFETY: the copied integer, Ok and Nil have no owning fields.
        drop(unsafe { wire.0.recycle() });
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<crate::Bytes<'arena, 'region>>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        text::<ID, false, false, Self>(wire, Self::EXPECTED)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for crate::Bytes<'arena, 'region>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        text::<ID, false, false, Self>(wire, Self::EXPECTED)
    }
}

impl<'a, 'd: 'a, const ID: u8> TryFrom<Reply<'_, 'a, 'd, ID>> for Shared {
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'_, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        owned(wire)
    }
}

impl<'a, 'd: 'a, const ID: u8> TryFrom<Reply<'_, 'a, 'd, ID>> for Option<Shared> {
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'_, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        owned(wire)
    }
}

fn owned<'a, 'd: 'a, const ID: u8, R: Output<Shared>>(
    wire: Reply<'_, 'a, 'd, ID>,
) -> Result<R, ReplyFailure<'a, 'd, ID>> {
    let (field, start) = match wire.0.get() {
        Event::Bulk(bytes) => (NonNull::from(bytes), 0),
        Event::Verbatim(bytes) => (NonNull::from(bytes), 4),
        Event::Nil if let Some(nil) = R::NIL => {
            // SAFETY: Nil has no owning fields.
            drop(unsafe { wire.0.recycle() });
            return Ok(nil);
        }
        _ => return Err(actual(wire, R::EXPECTED)),
    };
    // SAFETY: this node owns the entire matched bulk.
    let (mut bytes, held) = unsafe { frame::raw::Batch::select(field, wire.0) }.into_parts();
    if start != 0 {
        let end = bytes.as_ref().len();
        // SAFETY: the parser admitted the prefix and full payload within this owner.
        buffer::raw::Store::restrict(unsafe {
            buffer::raw::Input::from_parts(&mut bytes, start..end)
        });
    }
    let bytes = <Shared>::try_from(bytes).map_err(|error| ownership(error, held))?;
    Ok(R::from(bytes))
}

fn ownership<'a, 'd>(
    error: Rejected<Shared<resident::State<'d>>, AllocError>,
    held: retain::Held<'a, 'd>,
) -> reply::Decode<Bytes<'a, 'd>> {
    let (bytes, cause) = error.into_parts();
    let value = Bytes::new(bytes, held.into_parts().0);
    reply::Decode::Ownership { value, cause }
}

impl<'a, 'd: 'a, const ID: u8> TryFrom<Reply<'_, 'a, 'd, ID>> for Value {
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'_, 'a, 'd, ID>) -> Result<Self, ReplyFailure<'a, 'd, ID>> {
        let (event, held) = wire.0.into_parts();
        let own = |bytes, held| <Shared>::try_from(bytes).map_err(|error| ownership(error, held));
        Ok(match event {
            Event::Nil => Self::Nil,
            Event::Ok => Self::Ok,
            Event::Integer(n) => Self::Integer(n),
            Event::Boolean(value) => Self::Boolean(value),
            Event::Double(value) => Self::Double(value),
            Event::Status(bytes) => Self::Status(own(bytes, held)?),
            Event::Bulk(bytes) => Self::Bulk(own(bytes, held)?),
            Event::BigNumber(bytes) => Self::BigNumber(own(bytes, held)?),
            Event::Verbatim(bytes) => Self::Verbatim(own(bytes, held)?),
            Event::Error(bytes) => return Err(Server(Bytes::new(bytes, held.into_parts().0))),
            Event::Array(array) => Self::Array(Children::finish(array)?),
            Event::Map(array) => Self::Map(Children::finish(array)?),
            Event::Set(array) => Self::Set(Children::finish(array)?),
            Event::Attribute(array) => Self::Attribute(Children::finish(array)?),
        })
    }
}

struct Children<'s, 'd> {
    source: Result<Shared, Shared<resident::State<'d>>>,
    nodes: Tape<'s>,
    next: Key<Occupied>,
    original: Option<(NonNull<Value>, Span)>,
}

impl Children<'_, '_> {
    fn finish(array: frame::Array<'_, '_>) -> Result<Vec<Value>, list::Error> {
        let Some(next) = array.nodes.first() else {
            return Ok(Vec::new());
        };
        let mut input = Children {
            source: array.frame.try_owned(),
            nodes: array.nodes,
            next,
            original: None,
        };
        let values = input.array(array.len)?;
        if let (Ok(mut source), Some((mut slot, span))) = (input.source, input.original) {
            // SAFETY: the parsed span belongs to this unchanged backing and its
            // selected leaf has its final address in a successfully initialized Vec.
            buffer::raw::Store::restrict(unsafe {
                buffer::raw::Input::from_parts(&mut source, span.range())
            });
            if let Value::Bulk(bytes)
            | Value::Status(bytes)
            | Value::Error(bytes)
            | Value::BigNumber(bytes)
            | Value::Verbatim(bytes) = unsafe { slot.as_mut() }
            {
                *bytes = source;
            }
        }
        Ok(values)
    }

    fn array(&mut self, len: u32) -> Result<Vec<Value>, list::Error> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let block =
            array::raw::Block::try_new(len as usize, ()).map_err(list::Error::Allocation)?;
        let mut fill = array::raw::Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(mut vacant) => {
                    let slot = vacant.as_mut_ptr();
                    let value = match self.nodes.advance(&mut self.next).kind() {
                        Kind::Nil => Value::Nil,
                        Kind::Ok => Value::Ok,
                        Kind::Integer(n) => Value::Integer(n),
                        Kind::Boolean(value) => Value::Boolean(value),
                        Kind::Double(value) => Value::Double(value),
                        Kind::Status(span) => Value::Status(self.bytes(slot, span)?),
                        Kind::Bulk(span) => Value::Bulk(self.bytes(slot, span)?),
                        Kind::Error(span) => Value::Error(self.bytes(slot, span)?),
                        Kind::BigNumber(span) => Value::BigNumber(self.bytes(slot, span)?),
                        Kind::Verbatim(span) => Value::Verbatim(self.bytes(slot, span)?),
                        Kind::Array(len) => Value::Array(self.array(len)?),
                        Kind::Map(len) => Value::Map(self.array(len)?),
                        Kind::Set(len) => Value::Set(self.array(len)?),
                        Kind::Attribute(len) => Value::Attribute(self.array(len)?),
                    };
                    vacant.insert(value)
                }
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }

    fn bytes(&mut self, slot: NonNull<Value>, span: Span) -> Result<Shared, list::Error> {
        let Some((_, len)) = span.nonempty() else {
            return Ok(Shared::new());
        };
        let source = match &self.source {
            Ok(source) => source,
            Err(frame) => {
                // SAFETY: this admitted span selects exactly len bytes from its own frame.
                let bytes = unsafe {
                    buffer::raw::Slices::new(len, [frame::raw::bytes(frame.as_ref(), span)])
                };
                return bytes
                    .try_owned()
                    .map(|bytes| bytes.into_shared())
                    .map_err(|e| list::Error::Allocation(e.into()));
            }
        };
        if self.original.is_none() {
            self.original = Some((slot, span));
            return Ok(Shared::new());
        }
        // SAFETY: the parser admitted this positive extent against this original frame.
        let view = unsafe {
            buffer::raw::Source::nonempty(buffer::raw::Source::view(source, span.range()))
        };
        buffer::raw::Segment::try_share(&view).map_err(list::Error::Retain)
    }
}
