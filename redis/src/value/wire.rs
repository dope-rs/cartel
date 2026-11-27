use cartel_core::reply::retain;

use crate::client;
use crate::protocol::{parser, parser::frame};
use crate::value::{self, reply, scalar};
use reply::Fault;

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> frame::Wire<'id, S, ID>
where
    S: std::ops::Deref<Target = retain::Retained<'arena, 'region, frame::Stored<'s, 'region>>>
        + Into<value::Reply<'s, 'arena, 'region, ID>>,
{
    pub(crate) fn try_next(&self) -> Result<parser::Value<frame::Selection<'id>>, Fault<'id>> {
        self.next(self.root())
            .map(|read| read.value)
            .map_err(Fault::Server)
    }

    pub(crate) fn boolean(&self) -> Result<bool, Fault<'id>> {
        match self.try_next()? {
            parser::Value::Integer(value) => Ok(value != 0),
            parser::Value::Ok => Ok(true),
            parser::Value::Nil => Ok(false),
            actual => Err(Fault::expected(reply::Expectation::Boolean, actual)),
        }
    }

    pub(crate) fn opt_float(&self) -> Result<Option<f64>, Fault<'id>> {
        match self.try_next()? {
            parser::Value::Nil => Ok(None),
            value @ (parser::Value::Bulk(_) | parser::Value::Status(_)) => {
                self.number(value).map(Some)
            }
            parser::Value::Integer(value) => Ok(Some(value as f64)),
            actual => Err(Fault::expected(reply::Expectation::FloatOrNil, actual)),
        }
    }

    pub(crate) fn opt_unsigned(&self) -> Result<Option<u64>, Fault<'id>> {
        match self.try_next()? {
            parser::Value::Nil => Ok(None),
            value @ (parser::Value::Integer(_)
            | parser::Value::Bulk(_)
            | parser::Value::Status(_)) => self.to_u64(value).map(Some),
            actual => Err(Fault::expected(reply::Expectation::IntegerOrNil, actual)),
        }
    }

    pub(crate) fn signed(&self) -> Result<i64, Fault<'id>> {
        match self.try_next()? {
            parser::Value::Integer(value) => Ok(value),
            parser::Value::Bulk(span) | parser::Value::Status(span) => {
                scalar::signed(self.slice(span)).map_err(|reason| Fault::Integer { span, reason })
            }
            actual => Err(Fault::expected(reply::Expectation::Integer, actual)),
        }
    }

    pub(crate) fn unsigned(&self) -> Result<u64, Fault<'id>> {
        self.to_u64(self.try_next()?)
    }

    pub(crate) fn float(&self) -> Result<f64, Fault<'id>> {
        self.number(self.try_next()?)
    }

    pub(crate) fn coordinate(&self) -> Result<client::GeoCoord, Fault<'id>> {
        let array = self
            .array(self.root())
            .map_err(|error| Fault::mismatch(reply::Expectation::Array, error))?;
        let batch = array.exact::<2>().map_err(|error| Fault::ArrayLength {
            expected: 2,
            actual: error.actual,
        })?;
        let [first, second] = self.pair(batch);
        let first = self.number(first.map_err(Fault::Server)?)?;
        let second = self.number(second.map_err(Fault::Server)?)?;
        Ok(client::GeoCoord::new(first, second))
    }

    fn to_u64(&self, value: parser::Value<frame::Selection<'id>>) -> Result<u64, Fault<'id>> {
        match value {
            parser::Value::Integer(value) if value < 0 => Err(Fault::NegativeInteger(value)),
            parser::Value::Integer(value) => Ok(value as u64),
            parser::Value::Bulk(span) | parser::Value::Status(span) => {
                match scalar::unsigned(self.slice(span)) {
                    Ok(value) => Ok(value),
                    Err(scalar::Error::Negative(value)) => Err(Fault::NegativeInteger(value)),
                    Err(scalar::Error::Invalid(reason)) => Err(Fault::Integer { span, reason }),
                }
            }
            actual => Err(Fault::expected(reply::Expectation::Integer, actual)),
        }
    }

    pub(crate) fn number(
        &self,
        value: parser::Value<frame::Selection<'id>>,
    ) -> Result<f64, Fault<'id>> {
        match value {
            parser::Value::Bulk(span) | parser::Value::Status(span) => {
                scalar::parse_float(self.slice(span))
                    .map_err(|reason| Fault::Float { span, reason })
            }
            parser::Value::Integer(value) => Ok(value as f64),
            actual => Err(Fault::expected(reply::Expectation::Float, actual)),
        }
    }

    pub(crate) fn discard(self) -> Result<(), value::Bytes<'arena, 'region>> {
        let mut cursor = self.cursor();
        while let Some(batch) = cursor.batch::<1>() {
            cursor = match self.next(batch) {
                Ok(read) => read.cursor,
                Err(span) => return Err(self.project(span)),
            };
        }
        Ok(())
    }

    pub(crate) fn bytes<const TYPE_NAME: bool>(
        self,
    ) -> Result<value::Bytes<'arena, 'region>, client::ReplyError<'arena, 'region, ID>> {
        let value = match self.try_next() {
            Ok(value) => value,
            Err(error) => return Err(self.failure(error)),
        };
        let span = match value {
            parser::Value::Bulk(span) => span,
            parser::Value::Status(span) if TYPE_NAME => span,
            actual => {
                let expected = if TYPE_NAME {
                    reply::Expectation::TypeName
                } else {
                    reply::Expectation::Bulk
                };
                return Err(self.failure(Fault::expected(expected, actual)));
            }
        };
        Ok(self.project(span))
    }

    pub(crate) fn optional_bytes(
        self,
    ) -> Result<Option<value::Bytes<'arena, 'region>>, client::ReplyError<'arena, 'region, ID>>
    {
        let value = match self.try_next() {
            Ok(value) => value,
            Err(error) => return Err(self.failure(error)),
        };
        match value {
            parser::Value::Nil => Ok(None),
            parser::Value::Bulk(span) => Ok(Some(self.project(span))),
            actual => Err(self.failure(Fault::expected(reply::Expectation::BulkOrNil, actual))),
        }
    }

    pub(crate) fn pair_bytes(
        self,
    ) -> Result<
        (value::Bytes<'arena, 'region>, value::Bytes<'arena, 'region>),
        client::ReplyError<'arena, 'region, ID>,
    > {
        let array = match self.array(self.root()) {
            Ok(array) => array,
            Err(error) => {
                return Err(self.failure(Fault::mismatch(reply::Expectation::Array, error)));
            }
        };
        let batch = array
            .exact::<2>()
            .map_err(|error| reply::Decode::ArrayLength {
                expected: 2,
                actual: error.actual,
            })?;
        let [first, second] = self.pair(batch);
        let first = match first {
            Ok(parser::Value::Bulk(span)) => span,
            Ok(actual) => {
                return Err(self.failure(Fault::expected(reply::Expectation::Bulk, actual)));
            }
            Err(span) => return Err(self.failure(Fault::Server(span))),
        };
        let second = match second {
            Ok(parser::Value::Bulk(span)) => span,
            Ok(actual) => {
                return Err(self.failure(Fault::expected(reply::Expectation::Bulk, actual)));
            }
            Err(span) => return Err(self.failure(Fault::Server(span))),
        };
        let (frame, nodes, keep) = self.into_parts();
        let cloned_frame = match frame.try_clone() {
            Ok(frame) => frame,
            Err(error) => {
                drop(frame);
                drop(nodes);
                drop(keep);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let (credit, _) = keep.into_parts();
        let cloned_credit = match credit.as_ref().map(retain::Bytes::try_clone).transpose() {
            Ok(credit) => credit,
            Err(error) => {
                drop(credit);
                drop(cloned_frame);
                drop(frame);
                drop(nodes);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let pair = (
            value::Bytes::new(frame.project(first), credit),
            value::Bytes::new(cloned_frame.project(second), cloned_credit),
        );
        drop(nodes);
        Ok(pair)
    }
}
