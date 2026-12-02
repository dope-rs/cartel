use crate::protocol::{self, parser};
use o3::depot::array::copy;
use parser::limit;
use std::num;

#[derive(Clone, Copy, Default)]
pub(in crate::protocol::parser) enum Mode {
    #[default]
    Start,
    Marker(limit::End),
    Line {
        kind: protocol::Line,
        pending: Pending,
    },
    Bulk {
        end: limit::Body,
        slot: num::NonZero<u32>,
    },
}

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) struct Pending {
    pub(in crate::protocol::parser) start: limit::End,
    pub(in crate::protocol::parser) slot: num::NonZero<u32>,
}

pub(super) struct State {
    pub(in crate::protocol::parser) scan: usize,
    pub(in crate::protocol::parser) left: copy::Vec<num::NonZero<u32>, { parser::MAX_DEPTH }>,
    pub(in crate::protocol::parser) mode: Mode,
}

impl Mode {
    pub(in crate::protocol::parser) fn cursor(&self) -> usize {
        match self {
            Self::Start => 0,
            Self::Marker(end) => end.get(),
            Self::Line { pending, .. } => pending.start.get(),
            Self::Bulk { end, .. } => end.start() as usize,
        }
    }

    pub(in crate::protocol::parser) fn line(
        &mut self,
        kind: protocol::Line,
        start: limit::End,
        slot: num::NonZero<u32>,
    ) {
        *self = Self::Line {
            kind,
            pending: Pending { start, slot },
        };
    }

    pub(in crate::protocol::parser) fn bulk(&mut self, end: limit::Body, slot: num::NonZero<u32>) {
        *self = Self::Bulk { end, slot };
    }
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            scan: 0,
            left: copy::Vec::new(),
            mode: Mode::Start,
        }
    }

    pub(super) fn reset(&mut self) {
        self.scan = 0;
        self.left = copy::Vec::new();
        self.mode = Mode::Start;
    }

    pub(in crate::protocol::parser) fn finish_value(&mut self, end: limit::End) -> bool {
        loop {
            let Some(left) = self.left.last_mut() else {
                return true;
            };
            let Some(next) = num::NonZero::<u32>::new(left.get() - 1) else {
                self.left.pop();
                continue;
            };
            *left = next;
            self.mode = Mode::Marker(end);
            return false;
        }
    }

    /// The retained inline-array extent bounds parents by MAX_DEPTH - 1.
    pub(super) fn finish(&self, actual: limit::End) -> protocol::Error {
        match &self.mode {
            Mode::Start => protocol::Error::Unparsed {
                actual: actual.count(),
            },
            Mode::Marker(end) => match self.left.split_last() {
                Some((left, parents)) => protocol::Error::Truncated(protocol::Truncated::Value {
                    offset: end.count(),
                    depth: num::NonZero::<u8>::MIN.saturating_add(parents.len() as u8),
                    remaining: *left,
                }),
                None => protocol::Error::Unparsed {
                    actual: actual.count(),
                },
            },
            Mode::Line { kind, pending } => protocol::Error::Truncated(protocol::Truncated::Line {
                kind: *kind,
                start: pending.start.count(),
                actual: actual.count(),
            }),
            Mode::Bulk { end, .. } => protocol::Error::Truncated(protocol::Truncated::Bulk {
                actual: actual.count(),
                required: end.end().count(),
            }),
        }
    }
}
