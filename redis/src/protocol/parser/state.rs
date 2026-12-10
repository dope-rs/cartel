use crate::protocol::{self, parser};
use crate::value::numeric::Decimal;
use o3::depot::array::copy;
use parser::{limit, storage::sealed::Tag};
use std::num;

#[derive(Clone, Copy, Default)]
pub(in crate::protocol::parser) enum Mode {
    #[default]
    Start,
    Marker(limit::End, num::NonZero<u32>),
    Line(limit::Line),
    Group(
        limit::End,
        limit::End,
        protocol::Line,
        Tag,
        num::NonZero<u32>,
    ),
    Bulk {
        body: limit::Body,
        slot: num::NonZero<u32>,
        kind: protocol::Line,
    },
}

#[derive(Default)]
pub(super) struct State {
    pub(super) number: Decimal,
    pub(in crate::protocol::parser) left: copy::Vec<num::NonZero<u32>, { parser::MAX_DEPTH }>,
    pub(in crate::protocol::parser) mode: Mode,
}

impl State {
    /// The retained inline-array extent bounds parents by MAX_DEPTH - 1.
    pub(super) fn finish(&self, actual: limit::End) -> protocol::Error {
        match &self.mode {
            Mode::Start => protocol::Error::Unparsed {
                actual: actual.count(),
            },
            Mode::Marker(end, _) => match self.left.split_last() {
                Some((left, parents)) => protocol::Error::Truncated(protocol::Truncated::Value {
                    offset: end.count(),
                    depth: num::NonZero::<u8>::MIN.saturating_add(parents.len() as u8),
                    remaining: *left,
                }),
                None => protocol::Error::Unparsed {
                    actual: actual.count(),
                },
            },
            Mode::Line(limit::Line { kind, start, .. }) | Mode::Group(_, start, kind, ..) => {
                protocol::Error::Truncated(protocol::Truncated::Line {
                    kind: *kind,
                    start: start.count(),
                    actual: actual.count(),
                })
            }
            Mode::Bulk { body, .. } => protocol::Error::Truncated(protocol::Truncated::Bulk {
                actual: actual.count(),
                required: body.end().count(),
            }),
        }
    }
}
