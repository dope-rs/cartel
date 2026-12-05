use crate::{
    protocol::parser::frame::Reply,
    value::{self, reply, scalar},
};
use std::ptr;
impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for () {
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        wire.discard().map_err(reply::Failure::Server)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for i64 {
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value,
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::signed(frame.as_ref()) {
                    Ok(value) => value,
                    Err(reason) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let field = ptr::from_ref(frame);
                        return Err(reply::Failure::Number(reply::Number::Integer {
                            value: unsafe { super::raw::bytes(wire, field) },
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(super::raw::actual(wire, reply::Expectation::Integer));
            }
        };
        drop(wire);
        Ok(value)
    }
}

fn unsigned<'s, 'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'s, 'arena, 'region, ID>,
    expected: reply::Expectation,
) -> Result<u64, reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>> {
    let value = match wire.0.get() {
        value::Event::Integer(value) => {
            if *value < 0 {
                return Err(reply::Decode::NegativeInteger(*value).into());
            } else {
                *value as u64
            }
        }
        value::Event::Bulk(frame) | value::Event::Status(frame) => {
            match scalar::unsigned(frame.as_ref()) {
                Ok(value) => value,
                Err(scalar::Error::Negative(value)) => {
                    return Err(reply::Decode::NegativeInteger(value).into());
                }
                Err(scalar::Error::Invalid(reason)) => {
                    // SAFETY: the selected Shared is the entire owning payload.
                    let field = ptr::from_ref(frame);
                    return Err(reply::Failure::Number(reply::Number::Integer {
                        value: unsafe { super::raw::bytes(wire, field) },
                        cause: reason,
                    }));
                }
            }
        }
        _ => {
            return Err(super::raw::actual(wire, expected));
        }
    };
    drop(wire);
    Ok(value)
}

fn float<'s, 'arena, 'region: 'arena, const ID: u8>(
    wire: Reply<'s, 'arena, 'region, ID>,
    expected: reply::Expectation,
) -> Result<f64, reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>> {
    let value = match wire.0.get() {
        value::Event::Integer(value) => *value as f64,
        value::Event::Bulk(frame) | value::Event::Status(frame) => {
            match scalar::parse_float(frame.as_ref()) {
                Ok(value) => value,
                Err(reason) => {
                    // SAFETY: the selected Shared is the entire owning payload.
                    let field = ptr::from_ref(frame);
                    return Err(reply::Failure::Number(reply::Number::Float {
                        value: unsafe { super::raw::bytes(wire, field) },
                        cause: reason,
                    }));
                }
            }
        }
        _ => {
            return Err(super::raw::actual(wire, expected));
        }
    };
    drop(wire);
    Ok(value)
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for u64 {
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        unsigned(wire, reply::Expectation::Integer)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<u64>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        match wire.0.get() {
            value::Event::Nil => Ok(None),
            _ => unsigned(wire, reply::Expectation::IntegerOrNil).map(Some),
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for f64 {
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        float(wire, reply::Expectation::Float)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<f64>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        match wire.0.get() {
            value::Event::Nil => Ok(None),
            _ => float(wire, reply::Expectation::FloatOrNil).map(Some),
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>> for bool {
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value != 0,
            value::Event::Ok => true,
            value::Event::Nil => false,
            _ => {
                return Err(super::raw::actual(wire, reply::Expectation::Boolean));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Option<value::Bytes<'arena, 'region>>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let frame = match wire.0.get() {
            value::Event::Nil => return Ok(None),
            value::Event::Bulk(frame) => frame,
            _ => return Err(super::raw::actual(wire, reply::Expectation::BulkOrNil)),
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let field = ptr::from_ref(frame);
        Ok(Some(unsafe { super::raw::bytes(wire, field) }))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for value::Bytes<'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let frame = match wire.0.get() {
            value::Event::Bulk(frame) => frame,
            _ => {
                return Err(super::raw::actual(wire, reply::Expectation::Bulk));
            }
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let field = ptr::from_ref(frame);
        Ok(unsafe { super::raw::bytes(wire, field) })
    }
}
