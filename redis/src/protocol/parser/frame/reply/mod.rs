use crate::{
    client,
    protocol::parser::{
        self,
        frame::{self, Aggregate, Array, ArrayNode, Bulk, Groups, ReplyNode, groups::fault::Fault},
        storage,
    },
    value::{
        self,
        list::{Scan, coords},
        reply, scalar,
    },
};
use cartel_core::reply::retain;
use std::{
    marker,
    mem::{self, MaybeUninit},
};

pub(super) mod raw;
mod tryfrom;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(pub(crate) ReplyNode<'s, 'arena, 'region>);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'region>> {
        self.0.get()
    }

    pub fn decode<R>(
        self,
    ) -> Result<R, reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>>
    where
        R: TryFrom<Self>,
        R::Error: Into<reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>>,
    {
        R::try_from(self).map_err(Into::into)
    }
}

const _: [(); 4 * mem::size_of::<usize>()] = [(); mem::size_of::<Reply<'_, '_, '_>>()];

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    fn pair(
        self,
    ) -> Result<
        Pair<'s, 'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        let actual = match frame::raw::aggregate(self) {
            Aggregate::Nil(_) => 0,
            Aggregate::Other(wire) => return Err(raw::actual(wire, reply::Expectation::Array)),
            Aggregate::Array(owner) => match Pair::new(owner) {
                Ok(pair) => return Ok(pair),
                Err(owner) => owner.get().len(),
            },
        };
        Err(reply::Decode::ArrayLength {
            expected: 2,
            actual,
        }
        .into())
    }
}

struct Pair<'s, 'arena, 'region>(ArrayNode<'s, 'arena, 'region>);

impl<'s, 'arena, 'region> Pair<'s, 'arena, 'region> {
    fn new(owner: ArrayNode<'s, 'arena, 'region>) -> Result<Self, ArrayNode<'s, 'arena, 'region>> {
        if owner.get().len == 2 {
            Ok(Self(owner))
        } else {
            Err(owner)
        }
    }
}

fn coordinates(array: &Array<'_, '_>) -> Result<storage::Cursor<storage::Coordinate>, Fault> {
    let start = storage::Cursor {
        next: array.nodes.cursor().next,
        remaining: array.len,
        state: marker::PhantomData,
    };
    let mut cursor = start;
    while let Some(next) = cursor.pop() {
        let node = array.nodes.read(*next);
        *next = node.next();
        match node.kind() {
            parser::Kind::Nil => continue,
            parser::Kind::Array(2) => {}
            parser::Kind::Array(len) => {
                return Err(Fault::ArrayLength {
                    expected: 2,
                    actual: len as usize,
                });
            }
            actual => {
                return Err(Fault::expected(reply::Expectation::ArrayOrNil, actual));
            }
        }
        for _ in 0..2 {
            *next = array.number_next(*next)?;
        }
    }
    Ok(start)
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn type_name(
        self,
    ) -> Result<
        value::Bytes<'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        raw::text::<true, ID>(self)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let owner = match frame::raw::aggregate(wire) {
            Aggregate::Array(array) => array,
            Aggregate::Nil(nil) => {
                return Ok(coords::Coordinates {
                    coordinates: storage::Tape::empty().region(storage::Cursor::empty()),
                    _values: nil.release().into_parts().1,
                });
            }
            Aggregate::Other(wire) => return Err(raw::actual(wire, reply::Expectation::Array)),
        };
        let cursor = coordinates(owner.get());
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
    for (value::Bytes<'arena, 'region>, value::Bytes<'arena, 'region>)
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = wire.pair()?;
        let member = raw::first(&pair);
        let array = pair.0.get();
        let first = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(pair
                    .0
                    .failure(Fault::expected(reply::Expectation::Bulk, value)));
            }
        };
        let second = match array.nodes.read(member.next()).kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(pair
                    .0
                    .failure(Fault::expected(reply::Expectation::Bulk, value)));
            }
        };
        let (Array { frame, nodes, .. }, keep) = pair.0.into_parts();
        let cloned = match frame.try_clone() {
            Ok(frame) => frame,
            Err(error) => {
                drop(frame);
                drop(nodes);
                drop(keep);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let (credit, _) = keep.into_parts();
        let retained = match credit.as_ref().map(retain::Bytes::try_clone).transpose() {
            Ok(credit) => credit,
            Err(error) => {
                drop(credit);
                drop(cloned);
                drop(frame);
                drop(nodes);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let pair = (
            value::Bytes::new(frame::raw::project(frame, first), credit),
            value::Bytes::new(frame::raw::project(cloned, second), retained),
        );
        drop(nodes);
        Ok(pair)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = wire.pair()?;
        let member = raw::first(&pair);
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
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let owner = match frame::raw::aggregate(wire) {
            Aggregate::Array(array) => array,
            Aggregate::Nil(nil) => {
                drop(nil.release());
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: 0,
                }
                .into());
            }
            Aggregate::Other(wire) => return Err(raw::actual(wire, reply::Expectation::Array)),
        };
        let pair = match Pair::new(owner) {
            Ok(pair) => pair,
            Err(owner) => {
                let (array, keep) = owner.into_parts();
                let actual = array.len();
                drop(keep);
                drop(array);
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual,
                }
                .into());
            }
        };
        let member = raw::first(&pair);
        let array = pair.0.get();
        let span = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(pair
                    .0
                    .failure(Fault::expected(reply::Expectation::ScanCursor, value)));
            }
        };
        let cursor = match scalar::unsigned(array.slice(span)) {
            Ok(cursor) => cursor,
            Err(scalar::Error::Negative(value)) => {
                return Err(pair.0.failure(Fault::NegativeCursor(value)));
            }
            Err(scalar::Error::Invalid(reason)) => {
                return Err(pair.0.failure(Fault::Integer { span, reason }));
            }
        };
        let keys = array.nodes.read(member.next());
        let keys = match keys.kind() {
            parser::Kind::Array(len) => storage::Array {
                next: MaybeUninit::new(keys.next()),
                len,
            },
            parser::Kind::Nil => storage::Array {
                next: MaybeUninit::uninit(),
                len: 0,
            },
            value => {
                return Err(pair
                    .0
                    .failure(Fault::expected(reply::Expectation::Array, value)));
            }
        };
        match Groups::<1, Bulk<1>>::read(array, keys) {
            Ok(start) => Ok(Self {
                cursor,
                keys: Groups {
                    batch: pair.0.retained(),
                    cursor: start,
                },
            }),
            Err(fault) => Err(pair.0.reject(fault)),
        }
    }
}
