use crate::{
    protocol::parser::{
        self, Source as _,
        frame::{self, record},
    },
    value::reply,
};
use std::mem;

#[derive(Clone)]
pub(in crate::protocol::parser::frame) enum Fault {
    NegativeCursor(i64),
    ArrayMultiple {
        width: usize,
        actual: usize,
    },
    PairLength(u32),
    Expected(reply::Expectation, parser::Node),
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
    pub(in crate::protocol::parser::frame) fn project<C, P: Payload>(
        self,
        payload: P,
    ) -> reply::Failure<C, P::Bytes> {
        match self {
            Self::NegativeCursor(value) => reply::Decode::NegativeCursor(value).into(),
            Self::PairLength(actual) => reply::Decode::ArrayLength {
                expected: 2,
                actual: actual as usize,
            }
            .into(),
            Self::ArrayMultiple { width, actual } => {
                reply::Decode::ArrayMultiple { width, actual }.into()
            }
            Self::Expected(expected, actual) => {
                let actual = match actual.kind() {
                    parser::Kind::Nil => reply::Actual::Nil,
                    parser::Kind::Ok => reply::Actual::Ok,
                    parser::Kind::Integer(value) => reply::Actual::Integer(value),
                    parser::Kind::Status(span) => reply::Actual::Status(payload.bytes(span)),
                    parser::Kind::Bulk(span) => reply::Actual::Bulk(payload.bytes(span)),
                    parser::Kind::Array(len) => reply::Actual::Array { len: len as usize },
                    parser::Kind::Boolean(value) => reply::Actual::Boolean(value),
                    parser::Kind::Double(value) => reply::Actual::Double(value),
                    parser::Kind::BigNumber(span) => reply::Actual::BigNumber(payload.bytes(span)),
                    parser::Kind::Verbatim(span) => reply::Actual::Verbatim(payload.bytes(span)),
                    parser::Kind::Map(len) => reply::Actual::Aggregate {
                        line: crate::protocol::Line::Map,
                        len: len as usize,
                    },
                    parser::Kind::Set(len) => reply::Actual::Aggregate {
                        line: crate::protocol::Line::Set,
                        len: len as usize,
                    },
                    parser::Kind::Attribute(len) => reply::Actual::Aggregate {
                        line: crate::protocol::Line::Attribute,
                        len: len as usize,
                    },
                    parser::Kind::Error(span) => {
                        return reply::Failure::Server(payload.bytes(span));
                    }
                };
                actual.expected(expected)
            }
            Self::Float { span, reason } => reply::Failure::Number(reply::Number::Float {
                value: payload.bytes(span),
                cause: reason,
            }),
            Self::Integer { span, reason } => reply::Failure::Number(reply::Number::Integer {
                value: payload.bytes(span),
                cause: reason,
            }),
        }
    }
}

pub(in crate::protocol::parser::frame) trait Payload {
    type Bytes;
    fn bytes(self, span: parser::Span) -> Self::Bytes;
}

impl<'a> Payload for frame::Reader<'a, '_, '_> {
    type Bytes = &'a [u8];
    fn bytes(self, span: parser::Span) -> Self::Bytes {
        self.cursor.payload().as_ref().bytes(span)
    }
}

impl<'a, 'd> Payload for &mut crate::Bytes<'a, 'd> {
    type Bytes = crate::Bytes<'a, 'd>;
    fn bytes(self, span: parser::Span) -> Self::Bytes {
        record::project(mem::take(self), span)
    }
}

impl<'a, 'd> Payload for frame::GroupNode<'_, 'a, 'd> {
    type Bytes = crate::Bytes<'a, 'd>;
    fn bytes(self, span: parser::Span) -> Self::Bytes {
        let (archive, keep) = self.into_parts();
        frame::take(archive.into_chain().into_parts().1, keep, span)
    }
}

impl<'a, 'd> Payload for (frame::Array<'_, 'd>, frame::Held<'a, 'd>) {
    type Bytes = crate::Bytes<'a, 'd>;
    fn bytes(self, span: parser::Span) -> Self::Bytes {
        frame::take(self.0.nodes.into_parts().1, self.1, span)
    }
}
