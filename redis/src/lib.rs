pub use cartel_gen::transaction;
pub mod api;
pub mod client;
pub mod init;
mod port;
pub use port::Port;
#[doc(hidden)]
pub mod protocol;
pub mod request;
pub mod value;

/// A Redis reply whose bytes and children can outlive the connection.
#[derive(Debug)]
pub enum Value {
    Nil,
    Ok,
    Status(Shared),
    Integer(i64),
    Bulk(Shared),
    Array(Vec<Self>),
    Error(Shared),
    Boolean(bool),
    Double(f64),
    BigNumber(Shared),
    Verbatim(Shared),
    Map(Vec<Self>),
    Set(Vec<Self>),
    Attribute(Vec<Self>),
}

pub trait FromValue: Sized {
    type Error;
    fn from_value(value: Value) -> Result<Self, Self::Error>;
}

mod error;
pub use error::Error;

pub use cartel_core::{Bytes, deadline::RequestPhase};

use cartel_core::{deadline::Elapsed, frame::Policy, reply::recv::attach};
use client::GeoCoord;
use dope::core::driver::schedule::clock::timer;
use dope::core::{
    Errno,
    driver::route::{Identity, KeyTag},
};
use dope::manifold::client::{attempt, close, conn, deadline};
use dope::manifold::{client::conn::open, network::conn::egress::reserve::exact, service};
use dope::net::link::egress::{self, data};
use dope_fiber::{
    reply::{order, store, usage},
    task::wait,
};
use o3::{
    alloc,
    buffer::{hold, resident, storage::Shared, write::consume, write::consume::scope},
    depot::Bounds,
    mem::{Rejected, credit::fair, rc},
};
use port::command::Command;
use protocol::parser::{frame::Array, limit};
use std::{convert::Infallible, mem, ops, vec::IntoIter};
use value::{
    numeric::{self, Numeric},
    reply::{Actual, Decode, Expectation, Failure, rows},
};

type Buffer = data::Frame<Policy>;
type Endpoints<A> = service::Snapshot<service::Endpoint<A, A>>;
type StoredError = Failure<Rejected<Value, alloc::Error>, Shared>;
type ReplyFailure<'app, 'd, const ID: u8> = Failure<Error<'d, ID>, Bytes<'app, 'd>>;
type Response<'app, 's, 'd, T, R, const ID: u8, L = Infallible, K = conn::Id<'d, KeyTag<ID>>> =
    Command<'app, 's, 'd, T, Result<R, ReplyFailure<'app, 'd, ID>>, ID, L, K>;
type Stored<'s, 'd> = value::Event<Shared<resident::State<'d>>, Array<'s, 'd>>;
use port::submit::Queued;
type Path<const ID: u8> = ((<KeyTag<ID> as Identity>::Path, ()), (((),),));
type Lane<'a, 's, 'd, const ID: u8> = store::Lane<
    'a,
    'd,
    Stored<'s, 'd>,
    usage::Counted,
    client::Failure,
    Option<Queued>,
    true,
    0,
    Path<ID>,
>;

#[derive(Clone, Copy, Debug)]
pub enum Block {
    Inactive,
    Pool,
    Queue(fair::Cause<usize>),
}

/// Borrows an exact failure without moving its response or wake capabilities.
///
/// Wait failures expose their existing cause projection. Their retained wake
/// capability remains in the original [`Error`].
#[derive(Debug)]
pub enum Diagnostic<'a, 'd, const ID: u8 = 0> {
    Input(&'a scope::Error),
    ParserWait(&'a Bounds),
    Unavailable,
    ConnectionExhausted {
        key: &'a attempt::Id<'d, KeyTag<ID>>,
        cause: &'a open::Exhaustion,
    },
    Closed(&'a close::Reason),
    Receive(&'a Errno),
    Transmit(&'a conn::Transmit),
    Timeout(&'a deadline::Kind),
    RequestTimeout(&'a Elapsed),
    Protocol(&'a protocol::Error),
    Allocation(&'a alloc::Error),
    Exhausted(&'a alloc::Exhausted),
    Handshake(init::Failure<&'a [u8]>),
    InitReply(&'a init::Mismatch),
    UnexpectedResponse,
    ReplySlotEmpty,
    Reply(&'a attach::Error),
    Dispatch {
        blocked: &'a Block,
        wait: wait::Cause,
    },
    ResponseCapacity(&'a usage::Capacity),
    ResponseFront(&'a order::Front),
    Wait(wait::Cause),
    Deadline(&'a timer::Exhausted),
    Request(&'a request::Error),
    RequestEgress(&'a egress::Rejection),
    RequestReserve(&'a exact::Failure),
    ResponseFrameCapacity(&'a limit::Exceeded<limit::Frame>),
    ResponseRetain(&'a rc::Error),
    ResponseRetention(&'a hold::Error),
    ResponseStorageCapacity(&'a consume::Error),
    ResponseValueCapacity(&'a limit::Exceeded<limit::Value>),
}

impl Value {
    pub fn decode<T: FromValue>(self) -> Result<T, StoredError>
    where
        T::Error: Into<StoredError>,
    {
        T::from_value(self).map_err(Into::into)
    }

    fn expected(self, expected: Expectation) -> StoredError {
        let actual = match self {
            Self::Nil => Actual::Nil,
            Self::Ok => Actual::Ok,
            Self::Integer(n) => Actual::Integer(n),
            Self::Status(bytes) => Actual::Status(bytes),
            Self::Bulk(bytes) => Actual::Bulk(bytes),
            Self::Array(values) => Actual::Array { len: values.len() },
            Self::Boolean(value) => Actual::Boolean(value),
            Self::Double(value) => Actual::Double(value),
            Self::BigNumber(value) => Actual::BigNumber(value),
            Self::Verbatim(value) => Actual::Verbatim(value),
            Self::Map(values) => Actual::Aggregate {
                line: protocol::Line::Map,
                len: values.len(),
            },
            Self::Set(values) => Actual::Aggregate {
                line: protocol::Line::Set,
                len: values.len(),
            },
            Self::Attribute(values) => Actual::Aggregate {
                line: protocol::Line::Attribute,
                len: values.len(),
            },
            Self::Error(bytes) => return Failure::Server(bytes),
        };
        actual.expected(expected)
    }

    fn array(self, expected: Expectation) -> Result<Vec<Self>, StoredError> {
        match self {
            Self::Nil => Ok(Vec::new()),
            Self::Array(values) | Self::Map(values) | Self::Set(values) => Ok(values),
            other => Err(other.expected(expected)),
        }
    }
}

fn pair_length(values: Vec<Value>) -> Decode<Shared> {
    Decode::ArrayLength {
        expected: 2,
        actual: values.len(),
    }
}

trait Field: Sized {
    const EXPECTED: Expectation;
    const WIDTH: usize = 1;
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError>;
    fn row(first: Value, _: &mut IntoIter<Value>) -> Result<Self, StoredError> {
        Self::read(first, Self::EXPECTED)
    }
}

impl<T: Field> FromValue for T {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        Self::read(value, T::EXPECTED)
    }
}

impl<T: Field> Field for Option<T> {
    const EXPECTED: Expectation = T::EXPECTED.or_nil();
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError> {
        match value {
            Value::Nil => Ok(None),
            value => T::read(value, expected).map(Some),
        }
    }
}

impl<N: Numeric> Field for N {
    const EXPECTED: Expectation = <N as Numeric>::EXPECTED;
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError> {
        match value {
            Value::Integer(n) => N::integer(n),
            Value::Double(n) if let Some(value) = N::double(n) => Ok(value),
            Value::Status(bytes) | Value::Bulk(bytes) => {
                N::parse(bytes.as_ref()).map_err(|cause| N::failure(cause, bytes))
            }
            other => Err(other.expected(expected)),
        }
    }
    fn row(first: Value, _: &mut IntoIter<Value>) -> Result<Self, StoredError> {
        match (<N as Numeric>::EXPECTED, first) {
            (Expectation::Integer, Value::Integer(n)) => N::integer(n),
            (Expectation::Integer, other) => Err(other.expected(Expectation::Integer)),
            (expected, value) => N::read(value, expected),
        }
    }
}

impl Field for Shared {
    const EXPECTED: Expectation = Expectation::Bulk;
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError> {
        match value {
            Value::Bulk(bytes) => Ok(bytes),
            other => Err(other.expected(expected)),
        }
    }
}

impl Field for GeoCoord {
    const EXPECTED: Expectation = Expectation::Array;
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError> {
        let [lon, lat] = value.array(expected)?.try_into().map_err(pair_length)?;
        Ok(Self::new(lon.decode()?, lat.decode()?))
    }
}

impl FromValue for bool {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        match value {
            Value::Integer(n) => Ok(n != 0),
            Value::Boolean(value) => Ok(value),
            Value::Nil => Ok(false),
            Value::Ok => Ok(true),
            Value::Status(bytes) if bytes.as_ref() == b"OK" => Ok(true),
            other => Err(other.expected(Expectation::Boolean)),
        }
    }
}

impl FromValue for Value {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        match value {
            Self::Error(bytes) => Err(Failure::Server(bytes)),
            value => Ok(value),
        }
    }
}

impl FromValue for () {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        match value {
            Value::Error(bytes) => Err(Failure::Server(bytes)),
            Value::Array(values)
            | Value::Map(values)
            | Value::Set(values)
            | Value::Attribute(values) => values.into_iter().try_for_each(Self::from_value),
            _ => Ok(()),
        }
    }
}

impl FromValue for (u64, Vec<Shared>) {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        let values = value.array(Expectation::Array)?;
        let [cursor, keys] = values.try_into().map_err(pair_length)?;
        let bytes = Shared::read(cursor, Expectation::ScanCursor)?;
        let cursor = u64::parse(bytes.as_ref()).map_err(|cause| match cause {
            numeric::Error::Negative(n) => Decode::NegativeCursor(n).into(),
            numeric::Error::Invalid(cause) => i64::failure(cause, bytes),
        })?;
        Ok((cursor, keys.decode()?))
    }
}

impl<T: FromValue<Error: Into<StoredError>>> Field for (Shared, T) {
    const EXPECTED: Expectation = Expectation::Array;
    const WIDTH: usize = 2;
    fn read(value: Value, expected: Expectation) -> Result<Self, StoredError> {
        let [first, second] = value.array(expected)?.try_into().map_err(pair_length)?;
        let second = second.decode()?;
        Ok((first.decode()?, second))
    }
    fn row(first: Value, rest: &mut IntoIter<Value>) -> Result<Self, StoredError> {
        let second = rest.next().ok_or(Decode::ArrayLength {
            expected: 2,
            actual: 1,
        })?;
        Ok((first.decode()?, second.decode()?))
    }
}

impl FromValue for Vec<Value> {
    type Error = StoredError;
    fn from_value(value: Value) -> Result<Self, StoredError> {
        value.array(Expectation::Array)
    }
}

impl<T: Field> FromValue for Vec<T> {
    type Error = StoredError;
    fn from_value(mut value: Value) -> Result<Self, StoredError> {
        let values = match &mut value {
            Value::Array(values) | Value::Map(values) | Value::Set(values) => values,
            Value::Nil => return Ok(Vec::new()),
            _ => return Err(value.expected(Expectation::Array)),
        };
        let (width, actual) = (T::WIDTH, values.len());
        let rows = rows(actual, width)?;
        use o3::alloc::array::raw::{Block, Fill};
        let block = match Block::try_new(rows, ()) {
            Ok(block) => block,
            Err(cause) => return Err(Failure::Control(Rejected::new(value, cause))),
        };
        let mut values = mem::take(values).into_iter();
        let mut fill = Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let first = values
                        .next()
                        .ok_or(Decode::ArrayMultiple { width, actual })?;
                    let row = T::row(first, &mut values)?;
                    vacant.insert(row)
                }
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }
}
