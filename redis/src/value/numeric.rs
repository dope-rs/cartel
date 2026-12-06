use crate::value::reply;
use std::str;

pub(crate) enum Error {
    Invalid(reply::Invalid),
    Negative(i64),
}

pub(crate) trait Numeric: Sized {
    type Error;
    const EXPECTED: reply::Expectation;

    fn integer<C, B>(value: i64) -> Result<Self, reply::Failure<C, B>>;
    fn parse(bytes: &[u8]) -> Result<Self, Self::Error>;
    fn failure<C, B>(cause: Self::Error, bytes: impl Into<B>) -> reply::Failure<C, B>;
}

impl Numeric for f64 {
    type Error = reply::Float;
    const EXPECTED: reply::Expectation = reply::Expectation::Float;

    fn integer<C, B>(value: i64) -> Result<Self, reply::Failure<C, B>> {
        Ok(value as f64)
    }

    fn failure<C, B>(cause: Self::Error, bytes: impl Into<B>) -> reply::Failure<C, B> {
        reply::Failure::Number(reply::Number::Float {
            value: bytes.into(),
            cause,
        })
    }

    fn parse(bytes: &[u8]) -> Result<Self, Self::Error> {
        let value = str::from_utf8(bytes)
            .map_err(|error| reply::Float::Invalid(invalid_at(bytes, error.valid_up_to())))?;
        let error = match value.parse::<f64>() {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let Some((&first, tail)) = bytes.split_first() else {
            return Err(reply::Float::Invalid(reply::Invalid::Empty));
        };
        let (body, start) = if matches!(first, b'+' | b'-') {
            (tail, 1)
        } else {
            (bytes, 0)
        };
        let Some(&first) = body.first() else {
            return Err(reply::Float::Invalid(reply::Invalid::Missing {
                offset: start,
            }));
        };
        Err(reply::Float::Parse {
            error,
            cause: float_cause(bytes, first, body, start),
        })
    }
}

fn invalid_at(bytes: &[u8], offset: usize) -> reply::Invalid {
    match bytes.get(offset) {
        Some(&actual) => reply::Invalid::Byte { offset, actual },
        None => reply::Invalid::Missing { offset },
    }
}

fn float_cause(bytes: &[u8], first: u8, body: &[u8], start: usize) -> Option<reply::Invalid> {
    let named: Option<(&[u8], usize)> = match first.to_ascii_lowercase() {
        b'i' => Some((b"infinity", 3)),
        b'n' => Some((b"nan", 3)),
        _ => None,
    };
    if let Some((spelling, terminal)) = named {
        for (offset, (&actual, &expected)) in body.iter().zip(spelling).enumerate() {
            if actual.to_ascii_lowercase() != expected {
                return Some(reply::Invalid::Byte {
                    offset: start + offset,
                    actual,
                });
            }
        }
        if body.len() == terminal || body.len() == spelling.len() {
            return None;
        }
        if body.len() < spelling.len() {
            return Some(reply::Invalid::Missing {
                offset: start + body.len(),
            });
        }
        return body
            .get(spelling.len())
            .copied()
            .map(|actual| reply::Invalid::Byte {
                offset: start + spelling.len(),
                actual,
            });
    }

    let mut cursor = start;
    let mut digits = 0;
    while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
        cursor += 1;
        digits += 1;
    }
    if bytes.get(cursor).copied() == Some(b'.') {
        cursor += 1;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return Some(invalid_at(bytes, cursor));
    }
    if matches!(bytes.get(cursor).copied(), Some(b'e' | b'E')) {
        cursor += 1;
        if matches!(bytes.get(cursor).copied(), Some(b'+' | b'-')) {
            cursor += 1;
        }
        let exponent = cursor;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        if cursor == exponent {
            return Some(invalid_at(bytes, cursor));
        }
    }
    if let Some(actual) = bytes.get(cursor).copied() {
        return Some(reply::Invalid::Byte {
            offset: cursor,
            actual,
        });
    }
    None
}

impl Numeric for i64 {
    type Error = reply::Invalid;
    const EXPECTED: reply::Expectation = reply::Expectation::Integer;

    fn integer<C, B>(value: i64) -> Result<Self, reply::Failure<C, B>> {
        Ok(value)
    }

    fn failure<C, B>(cause: Self::Error, bytes: impl Into<B>) -> reply::Failure<C, B> {
        reply::Failure::Number(reply::Number::Integer {
            value: bytes.into(),
            cause,
        })
    }

    fn parse(bytes: &[u8]) -> Result<Self, Self::Error> {
        let (value, negative) = decimal::<{ i64::MAX as u64 }, true>(bytes)?;
        if negative {
            Ok((value as i64).wrapping_neg())
        } else {
            Ok(value as i64)
        }
    }
}

impl Numeric for u64 {
    type Error = Error;
    const EXPECTED: reply::Expectation = reply::Expectation::Integer;

    fn integer<C, B>(value: i64) -> Result<Self, reply::Failure<C, B>> {
        if value < 0 {
            Err(reply::Decode::NegativeInteger(value).into())
        } else {
            Ok(value as u64)
        }
    }

    fn failure<C, B>(cause: Self::Error, bytes: impl Into<B>) -> reply::Failure<C, B> {
        match cause {
            Error::Negative(n) => reply::Decode::NegativeInteger(n).into(),
            Error::Invalid(cause) => i64::failure(cause, bytes),
        }
    }

    fn parse(bytes: &[u8]) -> Result<Self, Self::Error> {
        unsigned::<true>(bytes)
    }
}

pub(crate) fn length(bytes: &[u8]) -> Result<u64, Error> {
    unsigned::<false>(bytes)
}

fn unsigned<const PLUS: bool>(bytes: &[u8]) -> Result<u64, Error> {
    let (value, negative) = decimal::<{ u64::MAX }, PLUS>(bytes).map_err(Error::Invalid)?;
    if negative && value != 0 {
        Err(Error::Negative((value as i64).wrapping_neg()))
    } else {
        Ok(value)
    }
}

fn decimal<const MAX: u64, const PLUS: bool>(bytes: &[u8]) -> Result<(u64, bool), reply::Invalid> {
    let Some((&first, tail)) = bytes.split_first() else {
        return Err(reply::Invalid::Empty);
    };
    const MIN: u64 = i64::MIN.unsigned_abs();
    let (value, negative, limit, safe) = if first.is_ascii_digit() {
        (u64::from(first - b'0'), false, MAX, MAX.ilog10() - 1)
    } else if first == b'-' || PLUS && first == b'+' {
        if tail.is_empty() {
            return Err(reply::Invalid::Missing { offset: 1 });
        }
        if first == b'-' {
            (0, true, MIN, MIN.ilog10())
        } else {
            (0, false, MAX, MAX.ilog10())
        }
    } else {
        return Err(reply::Invalid::Byte {
            offset: 0,
            actual: first,
        });
    };
    let (head, rest) = tail.split_at(tail.len().min(safe as usize));
    let value = accum::<false>(head, 1 + head.len(), value, 0)?;
    let value = accum::<true>(rest, bytes.len(), value, limit)?;
    Ok((value, negative))
}

fn accum<const CHECK: bool>(
    mut bytes: &[u8],
    end: usize,
    mut value: u64,
    limit: u64,
) -> Result<u64, reply::Invalid> {
    while let Some((&byte, tail)) = bytes.split_first() {
        if !byte.is_ascii_digit() {
            return Err(reply::Invalid::Byte {
                offset: end - bytes.len(),
                actual: byte,
            });
        }
        let digit = u64::from(byte - b'0');
        if CHECK && (value > limit / 10 || value == limit / 10 && digit > limit % 10) {
            return Err(reply::Invalid::Overflow {
                offset: end - bytes.len(),
            });
        }
        value = value.wrapping_mul(10).wrapping_add(digit);
        bytes = tail;
    }
    Ok(value)
}
