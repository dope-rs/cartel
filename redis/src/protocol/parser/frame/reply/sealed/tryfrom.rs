use crate::{
    protocol::parser::frame::{
        self, Reply,
        reply::sealed::{actual, discard, text},
    },
    value::{self, numeric::Numeric, reply},
};

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for () {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        discard(wire).map_err(reply::Failure::Server)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for i64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire, Self::EXPECTED)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for u64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire, Self::EXPECTED)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<u64>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        match wire.0.get() {
            value::Event::Nil => Ok(None),
            _ => frame::raw::number(wire, reply::Expectation::IntegerOrNil).map(Some),
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for f64 {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        frame::raw::number(wire, Self::EXPECTED)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<f64>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        match wire.0.get() {
            value::Event::Nil => Ok(None),
            _ => frame::raw::number(wire, reply::Expectation::FloatOrNil).map(Some),
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for bool {
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value != 0,
            value::Event::Ok => true,
            value::Event::Nil => false,
            _ => {
                return Err(actual(wire, reply::Expectation::Boolean));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<crate::Bytes<'arena, 'region>>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        match wire.0.get() {
            value::Event::Nil => Ok(None),
            _ => text::<ID, false, false>(wire, reply::Expectation::BulkOrNil).map(Some),
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for crate::Bytes<'arena, 'region>
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        text::<ID, false, false>(wire, reply::Expectation::Bulk)
    }
}
