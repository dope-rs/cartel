use o3::{alloc, buffer::resident, depot::queue::pool::fair::credit};

use std::{mem, num};

use crate::protocol::parser::frame::Step;
use cartel_core::memory;
use codec::staging::{Buffered, Policy};
use dope::manifold::client::{close, session::codec};

pub mod parser;
use parser::{capacity::Capacity, limit, storage::Storage};

#[derive(Clone, Copy, Debug)]
pub enum Number {
    Empty { offset: u32 },
    Missing { offset: u32 },
    Byte { offset: u32, actual: u8 },
    Overflow { offset: u32 },
}

#[derive(Clone, Copy, Debug)]
pub enum Line {
    Status,
    Server,
    Integer,
    Bulk,
    Array,
    Null,
    Boolean,
    Double,
    BigNumber,
    BlobError,
    Verbatim,
    Map,
    Set,
    Attribute,
    Push,
}

impl Line {
    pub(crate) fn is_raw(self) -> bool {
        matches!(
            self,
            Self::Status
                | Self::Server
                | Self::Null
                | Self::Boolean
                | Self::Double
                | Self::BigNumber
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Truncated {
    Value {
        offset: num::NonZero<u32>,
        depth: num::NonZero<u8>,
        remaining: num::NonZero<u32>,
    },
    Line {
        kind: Line,
        start: num::NonZero<u32>,
        actual: num::NonZero<u32>,
    },
    Bulk {
        actual: num::NonZero<u32>,
        required: num::NonZero<u32>,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum Error {
    Number {
        line: Line,
        cause: Number,
    },
    Length {
        line: Line,
        actual: i64,
    },
    Scalar {
        line: Line,
        offset: u32,
    },
    Marker {
        offset: u32,
        actual: u8,
    },
    Depth {
        actual: num::NonZero<u8>,
        maximum: num::NonZero<u8>,
        declared: num::NonZero<u32>,
    },
    Terminator {
        offset: u32,
        expected: u8,
        actual: u8,
    },
    Values {
        remaining: num::NonZero<u32>,
    },
    /// EOF was requested with bytes that no decode call has inspected.
    Unparsed {
        actual: num::NonZero<u32>,
    },
    Truncated(Truncated),
}

#[derive(Clone, Copy)]
pub enum Failure {
    Invalid(Error),
    FrameCapacity(limit::Exceeded<limit::Frame>),
    ValueCapacity(limit::Exceeded<limit::Value>),
}

const _: [(); 8] = [(); mem::size_of::<Number>()];
const _: [(); 1] = [(); mem::size_of::<Line>()];
const _: [(); 12] = [(); mem::size_of::<Truncated>()];
const _: [(); 16] = [(); mem::size_of::<Error>()];
const _: [(); 24] = [(); mem::size_of::<Failure>()];

type Cutoff<'d, const ID: u8> = credit::Cutoff<'d, crate::Path<ID>>;

#[derive(Clone, Copy, Default)]
pub(crate) enum Phase<'a, 's, 'd, const ID: u8> {
    #[default]
    Offline,
    Init(Step),
    Advance(Step),
    Unsolicited,
    Ready(crate::Lane<'a, 's, 'd, ID>),
}

impl<const ID: u8> Phase<'_, '_, '_, ID> {
    pub(crate) fn on_invalid(self) -> close::Policy {
        match self {
            Self::Init(_) | Self::Advance(_) | Self::Unsolicited => close::Policy::Permanent,
            Self::Offline | Self::Ready(_) => close::Policy::Reconnect,
        }
    }
}

#[derive(Default)]
pub struct ConnState<'a, 's, 'd, const ID: u8> {
    cutoff: Cutoff<'d, ID>,
    phase: Phase<'a, 's, 'd, ID>,
    pub(crate) sideband: Sideband,
    admitted: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Sideband {
    #[default]
    Reply,
    Ignore,
    Push,
}

impl<'a, 's, 'd, const ID: u8> ConnState<'a, 's, 'd, ID> {
    pub(crate) fn begin_init(&mut self, step: Step) {
        self.phase = Phase::Init(step);
    }

    pub(crate) fn advance_init(&mut self, step: Step) {
        self.phase = Phase::Advance(step);
    }

    pub(crate) fn frontier(&self) -> Option<Cutoff<'d, ID>> {
        self.admitted.then_some(self.cutoff)
    }

    pub(crate) fn advance(&mut self) {
        self.admitted = !self.cutoff.is_empty();
    }

    pub(crate) fn clear_cutoff(&mut self) {
        self.cutoff = Cutoff::<ID>::EMPTY;
        self.admitted = false;
    }

    pub(crate) const fn phase(&self) -> Phase<'a, 's, 'd, ID> {
        self.phase
    }

    pub(crate) fn mark_ready(&mut self, lane: crate::Lane<'a, 's, 'd, ID>) {
        self.clear_cutoff();
        self.phase = Phase::Ready(lane);
    }
}

#[derive(Clone, Copy)]
pub struct Codec<'a, 'd> {
    frame: limit::Bound<limit::Frame>,
    values: limit::Bound<limit::Value>,
    pub(crate) store: &'a Storage<'d>,
}

impl<'a, 'd> Codec<'a, 'd> {
    pub(crate) fn try_new(cap: Capacity, store: &'a mut Storage<'d>) -> Result<Self, alloc::Error> {
        *store = Storage::try_new(cap)?;
        Ok(Self {
            frame: cap.frame(),
            values: cap.values(),
            store,
        })
    }
}

impl<'storage, 'g> codec::Codec for Codec<'storage, 'g> {
    type Staging = Buffered;
    type State<'d, P: resident::Payer> = ();
    type Storage<S> = parser::Parser<'storage, 'g, S>;

    fn staging(&self) -> <Self::Staging as Policy>::Spec {
        memory::Ingress::try_staging(self.frame.get())
    }

    fn input<'d, S, P: resident::Payer>(
        &self,
        source: S,
        _: resident::Budget<'d, P>,
    ) -> (Self::Storage<S>, ()) {
        (parser::Parser::new(source, self.store), ())
    }
}
