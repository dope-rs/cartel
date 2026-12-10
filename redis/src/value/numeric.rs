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
    fn double(_: f64) -> Option<Self> {
        None
    }
    fn parse(bytes: &[u8]) -> Result<Self, Self::Error>;
    fn failure<C, B>(cause: Self::Error, bytes: impl Into<B>) -> reply::Failure<C, B>;
}

impl Numeric for f64 {
    type Error = reply::Float;
    const EXPECTED: reply::Expectation = reply::Expectation::Float;

    fn integer<C, B>(value: i64) -> Result<Self, reply::Failure<C, B>> {
        Ok(value as f64)
    }

    fn double(value: f64) -> Option<Self> {
        Some(value)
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
    let named: Option<&[u8]> = match first.to_ascii_lowercase() {
        b'i' => Some(b"infinity"),
        b'n' => Some(b"nan"),
        _ => None,
    };
    if let Some(spelling) = named {
        for (offset, (&actual, &expected)) in body.iter().zip(spelling).enumerate() {
            if actual.to_ascii_lowercase() != expected {
                return Some(reply::Invalid::Byte {
                    offset: start + offset,
                    actual,
                });
            }
        }
        return Some(invalid_at(bytes, start + body.len().min(spelling.len())));
    }

    let mut cursor = start;
    let mut digits = false;
    while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
        cursor += 1;
        digits = true;
    }
    if bytes.get(cursor).copied() == Some(b'.') {
        cursor += 1;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
            digits = true;
        }
    }
    if !digits {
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
        Ok(decimal(bytes, true)? as i64)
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
        let value = decimal(bytes, false).map_err(Error::Invalid)?;
        if value < 0 {
            return Err(Error::Negative(value as i64));
        }
        Ok(value as u64)
    }
}

fn decimal(bytes: &[u8], signed: bool) -> Result<i128, reply::Invalid> {
    let mut number = Decimal::default();
    number.read(bytes, 0, signed, true);
    number.finish(bytes)
}

#[derive(Default)]
pub(crate) struct Decimal {
    end: usize,
    value: u64,
    sign: Option<u8>,
}

impl Decimal {
    pub(crate) fn read(&mut self, bytes: &[u8], scan: usize, signed: bool, plus: bool) -> usize {
        let (mut end, mut value, sign) = if scan == 0 {
            match bytes.first().copied() {
                Some(first @ b'0'..=b'9') => (1, u64::from(first - b'0'), None),
                Some(first) if first == b'-' || plus && first == b'+' => (1, 0, Some(first)),
                _ => {
                    *self = Self::default();
                    return 0;
                }
            }
        } else if scan > self.end {
            return scan;
        } else {
            (self.end, self.value, self.sign)
        };
        let limit = if sign == Some(b'-') {
            i64::MIN.unsigned_abs()
        } else if signed {
            i64::MAX as u64
        } else {
            u64::MAX
        };
        let safe = bytes
            .len()
            .min(18 + usize::from(limit == u64::MAX) + usize::from(sign.is_some()));
        if end < safe {
            (end, value) = Self::take::<false>(&bytes[..safe], end, value, limit);
        }
        if end >= safe {
            (end, value) = Self::take::<true>(bytes, end, value, limit);
        }
        *self = Self { end, value, sign };
        end
    }

    fn take<const CHECK: bool>(
        bytes: &[u8],
        mut end: usize,
        mut value: u64,
        limit: u64,
    ) -> (usize, u64) {
        while let Some(&byte) = bytes.get(end) {
            let digit = u64::from(byte.wrapping_sub(b'0'));
            if digit > 9
                || CHECK && (value > limit / 10 || value == limit / 10 && digit > limit % 10)
            {
                break;
            }
            value = value.wrapping_mul(10).wrapping_add(digit);
            end += 1;
        }
        (end, value)
    }

    pub(crate) fn finish(&self, bytes: &[u8]) -> Result<i128, reply::Invalid> {
        let offset = self.end;
        if let Some(&actual) = bytes.get(offset) {
            return Err(if actual.is_ascii_digit() {
                reply::Invalid::Overflow { offset }
            } else {
                reply::Invalid::Byte { offset, actual }
            });
        }
        match (offset, self.sign) {
            (0, _) => Err(reply::Invalid::Empty),
            (1, Some(_)) => Err(reply::Invalid::Missing { offset }),
            (_, Some(b'-')) => Ok(-i128::from(self.value)),
            _ => Ok(i128::from(self.value)),
        }
    }
}
