use crate::{
    protocol::parser::{self, frame},
    value::{self, reply},
};
use cartel_core::reply::retain;
use o3::buffer::{resident, storage::Shared};

pub(in crate::protocol::parser::frame) enum Fault {
    NegativeCursor(i64),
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
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        let (credit, _) = keep.into_parts();
        match self {
            Self::NegativeCursor(value) => reply::Decode::NegativeCursor(value).into(),
            Self::ArrayLength { expected, actual } => {
                reply::Decode::ArrayLength { expected, actual }.into()
            }
            Self::Expected { expected, actual } => {
                let actual = match actual {
                    parser::Kind::Nil => reply::Actual::Nil,
                    parser::Kind::Ok => reply::Actual::Ok,
                    parser::Kind::Integer(value) => reply::Actual::Integer(value),
                    parser::Kind::Status(span) => reply::Actual::Status(value::Bytes::new(
                        frame::raw::project(frame, span),
                        credit,
                    )),
                    parser::Kind::Bulk(span) => reply::Actual::Bulk(value::Bytes::new(
                        frame::raw::project(frame, span),
                        credit,
                    )),
                    parser::Kind::Array(len) => reply::Actual::Array { len: len as usize },
                    parser::Kind::Error(span) => {
                        return reply::Failure::Server(value::Bytes::new(
                            frame::raw::project(frame, span),
                            credit,
                        ));
                    }
                };
                actual.expected(expected)
            }
            Self::Float { span, reason } => reply::Failure::Number(reply::Number::Float {
                value: value::Bytes::new(frame::raw::project(frame, span), credit),
                cause: reason,
            }),
            Self::Integer { span, reason } => reply::Failure::Number(reply::Number::Integer {
                value: value::Bytes::new(frame::raw::project(frame, span), credit),
                cause: reason,
            }),
        }
    }
}
