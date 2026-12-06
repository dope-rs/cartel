use crate::{
    client,
    protocol::parser::{
        self,
        frame::{
            self, Aggregate, Array, ArrayNode, ReplyNode, groups::fault::Fault, members::Members,
            rows,
        },
        storage::Coordinate,
    },
    value::{
        self,
        list::{Scan, coords},
        reply,
    },
};
use std::mem;

pub(super) mod sealed;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(pub(crate) ReplyNode<'s, 'arena, 'region>);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'region>> {
        self.0.get()
    }

    pub fn decode<R>(
        self,
    ) -> Result<R, reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>>
    where
        R: TryFrom<Self>,
        R::Error: Into<reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>>,
    {
        R::try_from(self).map_err(Into::into)
    }
}

const _: [(); 4 * mem::size_of::<usize>()] = [(); mem::size_of::<Reply<'_, '_, '_>>()];

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn type_name(
        self,
    ) -> Result<
        crate::Bytes<'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>,
    > {
        value::Text::<false>::try_from(self).map(value::Text::into_bytes)
    }

    fn pair(
        self,
    ) -> Result<
        Pair<'s, 'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>,
    > {
        let actual = match frame::raw::aggregate(self) {
            Aggregate::Nil(_) => 0,
            Aggregate::Other(wire) => return Err(sealed::actual(wire, reply::Expectation::Array)),
            Aggregate::Array(owner) if owner.get().len == 2 => return Ok(Pair(owner)),
            Aggregate::Array(owner) => owner.get().len(),
        };
        Err(reply::Decode::ArrayLength {
            expected: 2,
            actual,
        }
        .into())
    }
}

struct Pair<'s, 'arena, 'region>(ArrayNode<'s, 'arena, 'region>);

impl Pair<'_, '_, '_> {
    fn bulks(&self) -> Result<[parser::Span; 2], Fault> {
        fn bulk(kind: parser::Kind) -> Result<parser::Span, Fault> {
            match kind {
                parser::Kind::Bulk(span) => Ok(span),
                other => Err(Fault::expected(reply::Expectation::Bulk, other)),
            }
        }
        let member = sealed::first(self);
        Ok([
            bulk(member.kind())?,
            bulk(self.0.get().nodes.read(member.next()).kind())?,
        ])
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8, const OK: bool> TryFrom<Reply<'s, 'a, 'd, ID>>
    for value::Text<'a, 'd, OK>
{
    type Error = reply::Failure<crate::Error<'d, ID>, crate::Bytes<'a, 'd>>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let expected = if OK {
            reply::Expectation::Status
        } else {
            reply::Expectation::TypeName
        };
        sealed::text::<ID, true, OK>(wire, expected).map(Self)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let owner = match frame::raw::aggregate(wire) {
            Aggregate::Array(array) => array,
            Aggregate::Nil(nil) => {
                return Ok(coords::Coordinates {
                    coordinates: parser::Tape::empty().region(parser::Cursor::empty()),
                    _values: nil.release().into_parts().1,
                });
            }
            Aggregate::Other(wire) => return Err(sealed::actual(wire, reply::Expectation::Array)),
        };
        let stored = owner.get();
        let cursor = Members::<false>::decode::<2, Coordinate>(&mut stored.reader(), stored.len);
        let (Array { frame, nodes, .. }, keep) = owner.into_parts();
        match cursor {
            Ok(cursor) => {
                drop(frame);
                Ok(Self {
                    coordinates: nodes.region(cursor),
                    _values: keep.into_parts().1,
                })
            }
            Err(fault) => {
                drop(nodes);
                Err(fault.into_reply(frame, keep))
            }
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for (crate::Bytes<'arena, 'region>, crate::Bytes<'arena, 'region>)
{
    type Error = reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = wire.pair()?;
        let spans = match pair.bulks() {
            Ok(spans) => spans,
            Err(error) => return Err(pair.0.failure(error)),
        };
        let (Array { frame, nodes, .. }, keep) = pair.0.into_parts();
        let values = frame::raw::pair(crate::Bytes::new(frame, keep.into_parts().0), spans);
        drop(nodes);
        Ok(values.map_err(crate::Error::ResponseRetain)?)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = wire.pair()?;
        let member = sealed::first(&pair);
        let array = pair.0.get();
        let first = match array.number(member.kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(pair.0.failure(error));
            }
        };
        let second = match array.number(array.nodes.read(member.next()).kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(pair.0.failure(error));
            }
        };
        Ok(client::GeoCoord::new(first, second))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Scan<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = wire.pair()?;
        match Members::<false>::decode::<2, rows::Scan>(&mut pair.0.get().reader(), 2) {
            Ok((cursor, keys)) => Ok(Self {
                cursor,
                keys: pair.0.groups(keys),
            }),
            Err(fault) => Err(pair.0.reject(fault)),
        }
    }
}
