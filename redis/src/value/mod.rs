use std::{mem, ops};

use crate::{client, protocol::parser};
use cartel_core::reply::retain;
use list::{bulks, coords, pair};
use o3::{buffer::bytes::scope, mem::slot};
use parser::frame;

mod bytes;
pub mod list;
pub mod reply;
mod scalar;
mod wire;

pub use bytes::Bytes;
pub use frame::Wire;

pub type Input<'id, 'out, 's, 'arena, 'region, const ID: u8 = 0> = frame::Wire<
    'id,
    slot::Occupied<'out, retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>,
    ID,
>;

/// One validated RESP reply retaining exactly one frame and parser tape.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(
    retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>,
);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub(crate) fn into_parts(self) -> (frame::Stored<'s, 'region>, retain::Held<'arena, 'region>) {
        self.0.into_parts()
    }

    pub fn reader(&self) -> parser::Reader<'_, 's> {
        self.0.value().reader()
    }

    pub fn decode<R>(self) -> Result<R, client::ReplyError<'arena, 'region, ID>>
    where
        R: for<'id> TryFrom<frame::Wire<'id, Self, ID>>,
        for<'id> <R as TryFrom<frame::Wire<'id, Self, ID>>>::Error:
            Into<client::ReplyError<'arena, 'region, ID>>,
    {
        scope::Owner::with((), |token| {
            R::try_from(frame::Wire::new(self, token)).map_err(Into::into)
        })
    }
}

impl<'s, 'arena, 'region, const ID: u8> ops::Deref for Reply<'s, 'arena, 'region, ID> {
    type Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<'out, 's, 'arena, 'region, const ID: u8>
    From<slot::Occupied<'out, retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>>
    for Reply<'s, 'arena, 'region, ID>
{
    fn from(
        source: slot::Occupied<'out, retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>,
    ) -> Self {
        Self(source.into_inner())
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> From<frame::Wire<'id, S, ID>>
    for Reply<'s, 'arena, 'region, ID>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Self>,
{
    fn from(wire: frame::Wire<'id, S, ID>) -> Self {
        wire.into_reply()
    }
}

/// A copyable borrowed event in the pre-order RESP tape.
#[derive(Clone, Copy, Debug)]
pub enum Event<'a> {
    Nil,
    Ok,
    Status(&'a [u8]),
    Integer(i64),
    Bulk(&'a [u8]),
    Array { len: usize },
    Error(&'a [u8]),
}

const _: () =
    assert!(mem::size_of::<Reply<'static, 'static, 'static>>() == 8 * mem::size_of::<usize>());

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>> for ()
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        wire.discard().map_err(reply::Failure::Server)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>> for i64
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.signed();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>> for u64
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.unsigned();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>> for bool
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.boolean();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>> for f64
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.float();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for Option<u64>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.opt_unsigned();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for Option<f64>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.opt_float();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for client::GeoCoord
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let value = wire.coordinate();
        wire.finish(value)
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for Option<Bytes<'arena, 'region>>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        wire.optional_bytes()
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for Bytes<'arena, 'region>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        wire.bytes::<false>()
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for (Bytes<'arena, 'region>, Bytes<'arena, 'region>)
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        wire.pair_bytes()
    }
}

impl<'id, 's, 'arena, 'region, S, const W: usize, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for bulks::Groups<'s, 'arena, 'region, W>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let array = match wire.array(wire.root()) {
            Ok(array) => array,
            Err(error) => {
                return Err(wire.failure(reply::Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        wire.bulks::<W>(array)
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for bulks::Optional<'s, 'arena, 'region>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let array = match wire.array(wire.root()) {
            Ok(array) => array,
            Err(error) => {
                return Err(wire.failure(reply::Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        wire.optional(array)
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for pair::ScoredBulks<'s, 'arena, 'region>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let array = match wire.array(wire.root()) {
            Ok(array) => array,
            Err(error) => {
                return Err(wire.failure(reply::Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        wire.scored(array)
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        wire.coordinates()
    }
}

impl<'id, 's, 'arena, 'region, S, const ID: u8> TryFrom<frame::Wire<'id, S, ID>>
    for list::Scan<'s, 'arena, 'region>
where
    S: ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<Reply<'s, 'arena, 'region, ID>>,
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: frame::Wire<'id, S, ID>) -> Result<Self, Self::Error> {
        let outer = match wire.array(wire.root()) {
            Ok(outer) => outer,
            Err(error) => {
                return Err(wire.failure(reply::Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        let batch = match outer.exact::<2>() {
            Ok(batch) => batch,
            Err(error) => {
                wire.release();
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: error.actual,
                }
                .into());
            }
        };
        let (first, second) = wire.scan(batch);
        let span = match first {
            Ok(parser::Value::Bulk(span)) => span,
            Ok(actual) => {
                return Err(wire.failure(reply::Fault::expected(
                    reply::Expectation::ScanCursor,
                    actual,
                )));
            }
            Err(span) => return Err(wire.failure(reply::Fault::Server(span))),
        };
        let cursor = match scalar::unsigned(wire.slice(span)) {
            Ok(cursor) => cursor,
            Err(scalar::Error::Negative(value)) => {
                return Err(wire.failure(reply::Fault::NegativeCursor(value)));
            }
            Err(scalar::Error::Invalid(reason)) => {
                return Err(wire.failure(reply::Fault::Integer { span, reason }));
            }
        };
        let keys = match second {
            Ok(keys) => keys,
            Err(error) => {
                return Err(wire.failure(reply::Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        let keys = wire.bulks::<1>(keys)?;
        Ok(Self { cursor, keys })
    }
}
