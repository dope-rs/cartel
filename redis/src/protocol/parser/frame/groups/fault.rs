use crate::{
    protocol::parser::{self, frame},
    value::reply,
};
use cartel_core::reply::retain;
use o3::buffer::{resident, storage::Shared};
use std::convert::Infallible;

#[derive(Clone)]
pub(in crate::protocol::parser::frame) enum Fault {
    NegativeCursor(i64),
    ArrayMultiple {
        width: usize,
        actual: usize,
    },
    ArrayLength {
        expected: usize,
        actual: usize,
    },
    Expected {
        expected: reply::Expectation,
        actual: parser::Kind,
    },
    Float {
        span: parser::Span,
        reason: reply::Float,
    },
    Integer {
        span: parser::Span,
        reason: reply::Invalid,
    },
}

impl Fault {
    pub(in crate::protocol::parser::frame) const fn expected(
        expected: reply::Expectation,
        actual: parser::Kind,
    ) -> Self {
        Self::Expected { expected, actual }
    }

    pub(in crate::protocol::parser::frame) fn into_reply<'arena, 'region, const ID: u8>(
        self,
        frame: Shared<resident::State<'region>>,
        keep: retain::Held<'arena, 'region>,
    ) -> reply::Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>> {
        self.project((frame, keep))
    }

    pub(in crate::protocol::parser::frame) fn borrowed<'a>(
        &self,
        source: &'a frame::Array<'_, '_>,
    ) -> reply::Failure<Infallible, &'a [u8]> {
        self.clone().project(source)
    }

    fn project<C, P: Payload>(self, payload: P) -> reply::Failure<C, P::Bytes> {
        match self {
            Self::NegativeCursor(value) => reply::Decode::NegativeCursor(value).into(),
            Self::ArrayLength { expected, actual } => {
                reply::Decode::ArrayLength { expected, actual }.into()
            }
            Self::ArrayMultiple { width, actual } => {
                reply::Decode::ArrayMultiple { width, actual }.into()
            }
            Self::Expected { expected, actual } => {
                let actual = match actual {
                    parser::Kind::Nil => reply::Actual::Nil,
                    parser::Kind::Ok => reply::Actual::Ok,
                    parser::Kind::Integer(value) => reply::Actual::Integer(value),
                    parser::Kind::Status(span) => reply::Actual::Status(payload.get(span)),
                    parser::Kind::Bulk(span) => reply::Actual::Bulk(payload.get(span)),
                    parser::Kind::Array(len) => reply::Actual::Array { len: len as usize },
                    parser::Kind::Error(span) => return reply::Failure::Server(payload.get(span)),
                };
                actual.expected(expected)
            }
            Self::Float { span, reason } => reply::Failure::Number(reply::Number::Float {
                value: payload.get(span),
                cause: reason,
            }),
            Self::Integer { span, reason } => reply::Failure::Number(reply::Number::Integer {
                value: payload.get(span),
                cause: reason,
            }),
        }
    }
}

trait Payload {
    type Bytes;
    fn get(self, span: parser::Span) -> Self::Bytes;
}

impl<'a> Payload for &'a frame::Array<'_, '_> {
    type Bytes = &'a [u8];
    fn get(self, span: parser::Span) -> Self::Bytes {
        self.slice(span)
    }
}

impl<'a, 'd> Payload for (Shared<resident::State<'d>>, retain::Held<'a, 'd>) {
    type Bytes = crate::Bytes<'a, 'd>;
    fn get(self, span: parser::Span) -> Self::Bytes {
        frame::raw::project(crate::Bytes::new(self.0, self.1.into_parts().0), span)
    }
}
