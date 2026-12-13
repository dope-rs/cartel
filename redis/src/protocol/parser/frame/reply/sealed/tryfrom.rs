use crate::{
    Bytes, ReplyFailure, Value,
    protocol::parser::{
        Cursor, Kind, Source as _, Span,
        frame::{
            self, Archive, Groups, Reply, Response,
            groups::{self, Owner, fault::Fault, members},
            mismatch, record,
            reply::sealed::{actual, discard, text, verbatim},
        },
        storage::{Coordinate, Region},
    },
    value::{
        Event,
        list::{self, coords},
        numeric::Numeric,
        reply::{self, Expectation, Failure::Server, Output},
    },
};
use o3::{
    alloc::array,
    buffer::{
        self, resident,
        storage::{AllocError, Shared},
    },
    mem::{Rejected, rc},
};
use std::{mem, ops};

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for Response<'s, 'a, 'd, ID> {
    type Error = ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        if let Event::Error(_) = wire.0.get() {
            return Err(actual(wire, Expectation::Status));
        }
        Ok(Self(wire))
    }
}

fn decode<'r, 's, 'd, const W: usize, D: members::Decode<'r, 's, 'd, W>>(
    array: &'r frame::Array<'s, 'd>,
) -> Result<D::Value, Fault> {
    match array.len {
        0 => D::EMPTY,
        len => D::read(
            &mut members::Members::<false>::new(array.reader().cursor.walk(), len),
            len,
        ),
    }
}

impl<'s, 'a, 'd: 'a, const W: usize, const ID: u8, K: groups::Shape<W>>
    TryFrom<Reply<'s, 'a, 'd, ID>> for Groups<'s, 'a, 'd, W, K>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (event, seat) = wire.0.take_with();
        match event {
            Event::Array(array) | Event::Map(array) | Event::Set(array) => {
                let len = match decode::<W, K>(&array) {
                    Ok(len) => len,
                    Err(fault) => return Err(fault.project((array, seat.into_inner()))),
                };
                Ok(Self::new(seat.place(Archive::new(array.nodes)), len))
            }
            Event::Nil => Ok(Self {
                owner: Owner::Nil(seat),
            }),
            event => Err(mismatch(event, seat.into_inner(), Expectation::Array)),
        }
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>>
    for coords::Coordinates<'s, 'a, 'd>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (event, keep) = wire.0.into_parts();
        let (nodes, len) = match event {
            Event::Array(array) => match decode::<2, Coordinate>(&array) {
                Ok(len) => (Some(array.nodes.into_parts().0), len),
                Err(fault) => return Err(fault.project((array, keep))),
            },
            Event::Nil => (None, 0),
            event => return Err(mismatch(event, keep, Expectation::Array)),
        };
        Ok(Self {
            coordinates: Region { nodes, len },
            _values: keep.values,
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
        record::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for u64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        record::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for f64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        record::number(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, N: Numeric, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<N>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        record::number::<ID, N, Self>(wire)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for bool {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (event, held) = wire.0.into_parts();
        match event {
            Event::Integer(value) => Ok(value != 0),
            Event::Boolean(value) => Ok(value),
            Event::Ok => Ok(true),
            Event::Nil => Ok(false),
            event => Err(mismatch(event, held, Expectation::Boolean)),
        }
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
    let (event, held) = wire.0.into_parts();
    let bytes = match event {
        Event::Bulk(bytes) => bytes,
        Event::Verbatim(bytes) => verbatim(bytes),
        Event::Nil if let Some(nil) = R::NIL => return Ok(nil),
        event => return Err(mismatch(event, held, R::EXPECTED)),
    };
    let bytes = <Shared>::try_from(bytes).map_err(|error| ownership(error, held))?;
    Ok(R::from(bytes))
}

fn ownership<'a, 'd>(
    error: Rejected<Shared<resident::State<'d>>, AllocError>,
    held: frame::Held<'a, 'd>,
) -> reply::Decode<Bytes<'a, 'd>> {
    let (bytes, cause) = error.into_parts();
    let value = Bytes::new(bytes, held.bytes);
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
            Event::Error(bytes) => return Err(Server(Bytes::new(bytes, held.bytes))),
            Event::Array(array) => Self::Array(Children::finish(array)?),
            Event::Map(array) => Self::Map(Children::finish(array)?),
            Event::Set(array) => Self::Set(Children::finish(array)?),
            Event::Attribute(array) => Self::Attribute(Children::finish(array)?),
        })
    }
}

enum Source<'d> {
    Owned(Shared),
    Borrowed(Shared<resident::State<'d>>),
    Exhausted(rc::Error),
}

struct Children<'r, 's, 'd> {
    source: Source<'d>,
    nodes: Cursor<'r, 's, (), ()>,
}

impl Children<'_, '_, '_> {
    fn finish(array: frame::Array<'_, '_>) -> Result<Vec<Value>, list::Error> {
        let (nodes, frame) = array.nodes.into_parts();
        Children {
            source: match frame.try_owned() {
                Ok(frame) => Source::Owned(frame),
                Err(frame) => Source::Borrowed(frame),
            },
            nodes: nodes.cursor(),
        }
        .array(array.len)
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
                ops::ControlFlow::Continue(vacant) => {
                    let value = match record::advance(&mut self.nodes).kind() {
                        Kind::Nil => Value::Nil,
                        Kind::Ok => Value::Ok,
                        Kind::Integer(n) => Value::Integer(n),
                        Kind::Boolean(value) => Value::Boolean(value),
                        Kind::Double(value) => Value::Double(value),
                        Kind::Status(span) => Value::Status(self.bytes(span)?),
                        Kind::Bulk(span) => Value::Bulk(self.bytes(span)?),
                        Kind::Error(span) => Value::Error(self.bytes(span)?),
                        Kind::BigNumber(span) => Value::BigNumber(self.bytes(span)?),
                        Kind::Verbatim(span) => Value::Verbatim(self.bytes(span)?),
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

    fn bytes(&mut self, span: Span) -> Result<Shared, list::Error> {
        let range = span.range();
        if range.is_empty() {
            return Ok(Shared::new());
        }
        let original = match &mut self.source {
            Source::Owned(source) if range.end == source.len() => mem::take(source),
            Source::Owned(source) => match source.try_get(range.clone()) {
                Ok(Some(bytes)) => return Ok(bytes),
                Ok(None) => unreachable!("span"),
                Err(error) => {
                    let original = mem::take(source);
                    self.source = Source::Exhausted(error);
                    original
                }
            },
            Source::Exhausted(error) => return Err(list::Error::Retain(*error)),
            Source::Borrowed(frame) => {
                let slice = frame.as_ref().bytes(span);
                let Ok(Some(bytes)) = buffer::raw::Slices::try_new([slice]) else {
                    unreachable!("span")
                };
                return bytes
                    .try_owned()
                    .map(|bytes| bytes.into_shared())
                    .map_err(|e| list::Error::Allocation(e.into()));
            }
        };
        let Ok(bytes) = original.project(range) else {
            unreachable!("span")
        };
        Ok(bytes)
    }
}
