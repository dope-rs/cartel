use crate::{
    Bytes,
    protocol::parser::{
        self, Source as _,
        frame::{self, record},
        storage::Length,
    },
    value::reply,
};
use std::mem;

#[derive(Clone)]
pub(in crate::protocol::parser::frame) enum Fault {
    NegativeCursor(i64),
    ArrayMultiple(Length),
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
    pub(in crate::protocol::parser::frame) fn project<C, B>(
        self,
        payload: impl Payload<B>,
    ) -> reply::Failure<C, B> {
        match self {
            Self::NegativeCursor(value) => reply::Decode::NegativeCursor(value).into(),
            Self::PairLength(actual) => reply::Decode::ArrayLength {
                expected: 2,
                actual: actual as usize,
            }
            .into(),
            Self::ArrayMultiple(Length { width, actual }) => {
                reply::Decode::ArrayMultiple { width, actual }.into()
            }
            Self::Expected(expected, node) => frame::mismatch(node.event(()), payload, expected),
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

pub(in crate::protocol::parser::frame) trait Payload<T, B = parser::Span> {
    fn bytes(self, value: B) -> T;
}

impl<'a, 'd, T: reply::Output<Bytes<'a, 'd>>> Payload<T, frame::Data<'d>> for frame::Held<'a, 'd> {
    fn bytes(self, data: frame::Data<'d>) -> T {
        T::from(Bytes::new(data, self.bytes))
    }
}

impl<'a> Payload<&'a [u8]> for frame::Reader<'a, '_, '_> {
    fn bytes(self, span: parser::Span) -> &'a [u8] {
        self.cursor.payload().as_ref().bytes(span)
    }
}

impl<'a, 'd> Payload<Bytes<'a, 'd>> for &mut Bytes<'a, 'd> {
    fn bytes(self, span: parser::Span) -> Bytes<'a, 'd> {
        record::project(mem::take(self), span)
    }
}

impl<'a, 'd> Payload<Bytes<'a, 'd>> for frame::GroupNode<'_, 'a, 'd> {
    fn bytes(self, span: parser::Span) -> Bytes<'a, 'd> {
        let (archive, keep) = self.into_parts();
        frame::take(archive.into_chain().into_parts().1, keep, span)
    }
}

impl<'a, 'd> Payload<Bytes<'a, 'd>> for (frame::Array<'_, 'd>, frame::Held<'a, 'd>) {
    fn bytes(self, span: parser::Span) -> Bytes<'a, 'd> {
        frame::take(self.0.nodes.into_parts().1, self.1, span)
    }
}
