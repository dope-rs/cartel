use crate::value::numeric::Numeric;
use o3::buffer::storage::{AllocError, Shared};
use std::{convert::Infallible, num::ParseFloatError};

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Expectation {
    Status,
    Queued,
    Boolean,
    Bulk,
    BulkOrNil,
    Integer,
    IntegerOrNil,
    Float,
    FloatOrNil,
    Array,
    ArrayOrNil,
    ScanCursor,
    TypeName,
}

impl Expectation {
    pub(crate) const fn or_nil(self) -> Self {
        match self {
            Self::Bulk => Self::BulkOrNil,
            Self::Integer => Self::IntegerOrNil,
            Self::Float => Self::FloatOrNil,
            Self::Array => Self::ArrayOrNil,
            other => other,
        }
    }
}

pub(crate) trait Output<T>: From<T> {
    const NIL: Option<Self> = None;
    const EXPECTED: Expectation;
}

impl<N: Numeric> Output<N> for N {
    const EXPECTED: Expectation = <N as Numeric>::EXPECTED;
}

impl<'a, 'd> Output<crate::Bytes<'a, 'd>> for crate::Bytes<'a, 'd> {
    const EXPECTED: Expectation = Expectation::Bulk;
}

impl Output<Shared> for Shared {
    const EXPECTED: Expectation = Expectation::Bulk;
}

impl<T: Output<T>> Output<T> for Option<T> {
    const NIL: Option<Self> = Some(None);
    const EXPECTED: Expectation = T::EXPECTED.or_nil();
}

#[derive(Debug)]
pub enum Actual<B> {
    Nil,
    Ok,
    Status(B),
    Integer(i64),
    Bulk(B),
    Array {
        len: usize,
    },
    Boolean(bool),
    Double(f64),
    BigNumber(B),
    Verbatim(B),
    Aggregate {
        line: crate::protocol::Line,
        len: usize,
    },
}

impl<C, B> From<Infallible> for Failure<C, B> {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

#[derive(Debug)]
pub enum Decode<B> {
    Expected {
        expected: Expectation,
        actual: Actual<B>,
    },
    NegativeInteger(i64),
    NegativeCursor(i64),
    Ownership {
        value: B,
        cause: AllocError,
    },
    ArrayLength {
        expected: usize,
        actual: usize,
    },
    ArrayMultiple {
        width: usize,
        actual: usize,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum Invalid {
    Empty,
    Missing { offset: usize },
    Byte { offset: usize, actual: u8 },
    Overflow { offset: usize },
}

/// A byte-level rejection or the original float conversion error and its diagnostic.
#[derive(Clone, Debug)]
pub enum Float {
    Invalid(Invalid),
    Parse {
        error: ParseFloatError,
        cause: Option<Invalid>,
    },
}

#[derive(Debug)]
pub enum Number<B> {
    Float { value: B, cause: Float },
    Integer { value: B, cause: Invalid },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Control,
    Server,
    Number,
    Decode,
}

/// Command failures retain the exact route of their control cause.
#[derive(Debug)]
pub enum Failure<C, B> {
    Control(C),
    Server(B),
    Number(Number<B>),
    Decode(Decode<B>),
}

impl<B> Actual<B> {
    pub(crate) fn expected<C>(self, expected: Expectation) -> Failure<C, B> {
        Decode::Expected {
            expected,
            actual: self,
        }
        .into()
    }
}

impl<B: AsRef<[u8]>> Actual<B> {
    pub fn as_ref(&self) -> Actual<&[u8]> {
        match self {
            Self::Nil => Actual::Nil,
            Self::Ok => Actual::Ok,
            Self::Status(value) => Actual::Status(value.as_ref()),
            Self::Integer(value) => Actual::Integer(*value),
            Self::Bulk(value) => Actual::Bulk(value.as_ref()),
            Self::Array { len } => Actual::Array { len: *len },
            Self::Boolean(value) => Actual::Boolean(*value),
            Self::Double(value) => Actual::Double(*value),
            Self::BigNumber(value) => Actual::BigNumber(value.as_ref()),
            Self::Verbatim(value) => Actual::Verbatim(value.as_ref()),
            Self::Aggregate { line, len } => Actual::Aggregate {
                line: *line,
                len: *len,
            },
        }
    }
}

impl<B: AsRef<[u8]>> Decode<B> {
    pub fn as_ref(&self) -> Decode<&[u8]> {
        match self {
            Self::Expected { expected, actual } => Decode::Expected {
                expected: *expected,
                actual: actual.as_ref(),
            },
            Self::NegativeInteger(value) => Decode::NegativeInteger(*value),
            Self::NegativeCursor(value) => Decode::NegativeCursor(*value),
            Self::Ownership { value, cause } => Decode::Ownership {
                value: value.as_ref(),
                cause: *cause,
            },
            Self::ArrayLength { expected, actual } => Decode::ArrayLength {
                expected: *expected,
                actual: *actual,
            },
            Self::ArrayMultiple { width, actual } => Decode::ArrayMultiple {
                width: *width,
                actual: *actual,
            },
        }
    }
}

impl<B: AsRef<[u8]>> Number<B> {
    pub fn as_ref(&self) -> Number<&[u8]> {
        match self {
            Self::Float { value, cause } => Number::Float {
                value: value.as_ref(),
                cause: cause.clone(),
            },
            Self::Integer { value, cause } => Number::Integer {
                value: value.as_ref(),
                cause: *cause,
            },
        }
    }
}

impl<'region, const ID: u8, B> From<crate::Error<'region, ID>>
    for Failure<crate::Error<'region, ID>, B>
{
    fn from(error: crate::Error<'region, ID>) -> Self {
        Self::Control(error)
    }
}

impl<C, B> From<Decode<B>> for Failure<C, B> {
    fn from(error: Decode<B>) -> Self {
        Self::Decode(error)
    }
}

pub(crate) fn rows<B>(actual: usize, width: usize) -> Result<usize, Decode<B>> {
    if actual.is_multiple_of(width) {
        Ok(actual / width)
    } else {
        Err(Decode::ArrayMultiple { width, actual })
    }
}

impl<C, B> Failure<C, B> {
    pub fn kind(&self) -> Kind {
        match self {
            Self::Control(_) => Kind::Control,
            Self::Server(_) => Kind::Server,
            Self::Number(_) => Kind::Number,
            Self::Decode(_) => Kind::Decode,
        }
    }
}

impl<'region, const ID: u8> Failure<crate::Error<'region, ID>, crate::Bytes<'_, 'region>> {
    pub fn diagnostic(&self) -> Failure<crate::Diagnostic<'_, 'region, ID>, &[u8]> {
        match self {
            Self::Control(cause) => Failure::Control(cause.diagnostic()),
            Self::Server(value) => Failure::Server(value.as_ref()),
            Self::Number(cause) => Failure::Number(cause.as_ref()),
            Self::Decode(cause) => Failure::Decode(cause.as_ref()),
        }
    }
}
