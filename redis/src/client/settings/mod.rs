use o3::{
    base::time::Positive,
    buffer::{hold::limits::Bound, pool},
    depot::{capacity::Count, queue::pool::fair},
};
mod error;
use std::{num::NonZero, time};

use cartel_core::{
    memory::{self, Ingress, Layout},
    reply::layout,
};
use dope::core::{executor::task::wait, io::transfer};
use dope::net::link::egress;
pub use error::Error;
use parser::{capacity, limit};

use crate::protocol::parser::{self, storage};
use dope_fiber::reply::usage;
pub const DEFAULT_BACKOFF: time::Duration = time::Duration::from_millis(500);
pub const DEFAULT_BACKOFF_MAXIMUM: time::Duration = time::Duration::from_secs(512);
pub const MAX_FRAME_CAPACITY: usize = 16 * 1024 * 1024;
const _: () = {
    assert!(MAX_FRAME_CAPACITY != 0 && MAX_FRAME_CAPACITY <= transfer::MAX_BYTES);
    assert!(layout::MAXIMUM_ENTRIES.get() <= u32::MAX as usize / 2);
};
const DEFAULT_WINDOW: Positive = Positive::from_secs::<30>();
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Config {
    waiters: wait::Capacity,
    parser: capacity::Capacity,
    pub(crate) window: Positive,
    memory: MemoryBound,
    pool: pool::Layout,
    bulk: Option<pool::Layout>,
    queue: fair::Plan,
    arena: layout::Layout<true>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Bulk {
    entries: usize,
    frame_bytes: usize,
}

/// Physical upper bound for driver-retained payload buffers and parser tape; fixed routing/wait metadata, allocator metadata, and transferred values are excluded.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct MemoryBound {
    /// Total fixed request-frame allocation.
    pub request_bytes: usize,
    /// Logical completed-response allowance within the resident budget.
    pub response_bytes: usize,
    /// Physical ceiling for policy-compliant admitted responses.
    pub response_resident_bytes: Bound,
    pub ingress: Ingress,
    pub egress: egress::Config,
    /// Physical allocation budget for responses, partial ingress, and pending frames.
    pub resident_bytes: Bound,
    pub parse_tape_bytes: usize,
    pub total_bytes: Bound,
}

impl Bulk {
    pub const fn new(items: usize, bytes: usize) -> Self {
        Self {
            entries: items,
            frame_bytes: bytes,
        }
    }

    fn layout(self, base: usize) -> Result<pool::Layout, Error> {
        Field::BulkEntry.nonzero(self.entries)?;
        Field::BulkFrame.nonzero(self.frame_bytes)?;
        if self.frame_bytes <= base {
            return Err(Error::NotGreater {
                field: Field::BulkFrame,
                actual: self.frame_bytes,
                base,
            });
        }
        Field::BulkFrame.at_most(self.frame_bytes, MAX_FRAME_CAPACITY)?;
        pool::Layout::new(self.entries, self.frame_bytes).map_err(Error::BulkPool)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Capacities {
    /// Physical connections and independent response lanes.
    pub connections: usize,
    /// Fibers allowed to wait in each independent dispatch or lease class.
    pub admission_waiters: usize,
    /// Requests admitted across all connections.
    pub inflight: usize,
    /// Bytes available to encode one request frame.
    pub request_frame_bytes: usize,
    /// Logical RESP frame bytes retained across all admitted responses.
    pub response_bytes: usize,
    /// RESP values retained across all admitted responses.
    pub response_values: usize,
    /// Largest accepted RESP frame in bytes.
    pub response_frame_bytes: usize,
    /// Largest accepted RESP frame in parsed values.
    pub response_frame_values: usize,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Field {
    Connection,
    Waiter,
    Inflight,
    RequestFrame,
    BulkEntry,
    BulkFrame,
    EgressEntries,
    EgressResident,
    Response,
    ResponseValue,
    ResponseFrame,
    ResponseFrameValue,
    ParserValue,
    ParserLane,
}

impl Field {
    fn nonzero(self, actual: usize) -> Result<(), Error> {
        if actual == 0 {
            Err(Error::Zero(self))
        } else {
            Ok(())
        }
    }

    fn above(self, actual: usize, maximum: usize) -> Error {
        Error::Above {
            field: self,
            actual,
            maximum,
        }
    }

    fn at_most(self, actual: usize, maximum: usize) -> Result<(), Error> {
        if actual > maximum {
            Err(self.above(actual, maximum))
        } else {
            Ok(())
        }
    }

    fn narrow(self, actual: usize, maximum: u32) -> Result<u32, Error> {
        self.at_most(actual, maximum as usize)?;
        Ok(actual as u32)
    }

    fn bound<K>(self, value: u32) -> Result<limit::Bound<K>, Error> {
        Ok(limit::Bound::new(
            NonZero::new(value).ok_or(Error::Zero(self))?,
        ))
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Calc {
    ResidentAndRequest,
    TotalBytes,
}

impl Config {
    pub const fn connections(&self) -> usize {
        self.parser.connections()
    }

    pub const fn waiters(&self) -> wait::Capacity {
        self.waiters
    }

    pub const fn inflight(&self) -> usize {
        self.pool.slots() as usize
    }

    pub const fn request_pool(&self) -> pool::Layout {
        self.pool
    }

    pub(crate) const fn bulk_pool(&self) -> Option<pool::Layout> {
        self.bulk
    }

    pub const fn queue(&self) -> fair::Plan {
        self.queue
    }

    pub const fn parser(&self) -> capacity::Capacity {
        self.parser
    }

    pub const fn max_frame(&self) -> limit::Bound<limit::Frame> {
        self.parser.frame()
    }

    pub const fn frame_values(&self) -> limit::Bound<limit::Value> {
        self.parser.values()
    }

    pub const fn memory_bound(&self) -> MemoryBound {
        self.memory
    }

    pub(crate) const fn arena(&self) -> layout::Layout<true> {
        self.arena
    }
}

pub struct Builder<const FRAME: usize = MAX_FRAME_CAPACITY> {
    caps: Capacities,
    bulk: Option<Bulk>,
    parser_lanes: Option<usize>,
    window: Positive,
}

impl Builder {
    pub const fn new(cap: Capacities) -> Self {
        Self {
            caps: cap,
            bulk: None,
            parser_lanes: None,
            window: DEFAULT_WINDOW,
        }
    }
}

impl<const FRAME: usize> Builder<FRAME> {
    /// Sets the compile-time ceiling for `response_frame_bytes`.
    pub const fn frame_limit<const LIMIT: usize>(self) -> Builder<LIMIT> {
        const { assert!(LIMIT != 0 && LIMIT <= transfer::MAX_BYTES, "frame limit") };
        let Self {
            caps,
            bulk,
            parser_lanes: lanes,
            window,
        } = self;
        Builder {
            caps,
            bulk,
            parser_lanes: lanes,
            window,
        }
    }

    pub const fn window(mut self, span: Positive) -> Self {
        self.window = span;
        self
    }

    pub const fn bulk(mut self, bulk: Bulk) -> Self {
        self.bulk = Some(bulk);
        self
    }

    pub const fn parser_lanes(mut self, lanes: usize) -> Self {
        self.parser_lanes = Some(lanes);
        self
    }

    pub fn build(self) -> Result<Config, Error> {
        let Capacities {
            connections: conns,
            admission_waiters: waits,
            inflight: flight,
            request_frame_bytes: req,
            response_bytes: bytes,
            response_values: vals,
            response_frame_bytes: frame,
            response_frame_values: nodes,
        } = self.caps;
        Field::Connection.nonzero(conns)?;
        let lanes = self.parser_lanes.unwrap_or(conns.min(4));
        Field::ParserLane.nonzero(lanes)?;
        Field::ParserLane.at_most(lanes, conns)?;
        Field::Waiter.nonzero(waits)?;
        Field::Waiter.at_most(waits, usize::MAX / 4 + 1)?;
        Field::Inflight.nonzero(flight)?;
        Field::RequestFrame.nonzero(req)?;
        Field::Response.nonzero(bytes)?;
        Field::ResponseValue.nonzero(vals)?;
        if flight < conns {
            return Err(Error::Below {
                field: Field::Inflight,
                actual: flight,
                minimum: conns,
            });
        }
        if vals < flight {
            return Err(Error::Below {
                field: Field::ResponseValue,
                actual: vals,
                minimum: flight,
            });
        }
        Field::ResponseFrame.at_most(frame, bytes)?;
        Field::ResponseFrameValue.at_most(nodes, vals)?;
        let frame = Field::ResponseFrame.narrow(frame, FRAME as u32)?;
        let frame = Field::ResponseFrame.bound(frame)?;
        let limit = frame.get();
        let peers = Field::Connection.narrow(conns, u32::MAX)?;
        let slots = Field::Inflight.narrow(flight, layout::MAXIMUM_ENTRIES.get() as u32)?;
        Field::RequestFrame.at_most(req, u32::MAX as usize)?;
        let retained = Field::ResponseValue.narrow(vals, u32::MAX)?;
        let nodes = Field::ResponseFrameValue.bound(nodes as u32)?;
        let count = nodes.get();
        let parser =
            capacity::Capacity::try_with(peers, lanes as u32, frame, nodes, retained, slots)
                .map_err(|capacity::Error::Above { actual, maximum }| {
                    Field::ParserValue.above(actual, maximum)
                })?;
        let direct = pool::Layout::new(flight, req).map_err(Error::RequestPool)?;
        let large = self.bulk.map(|bulk| bulk.layout(req)).transpose()?;
        let queue = fair::Plan::new(flight, conns).map_err(Error::RequestQueue)?;
        let arena = layout::Layout::one(
            layout::Lanes::new(conns),
            layout::Entries::new(flight),
            usage::Bytes::new(bytes),
            vals,
            usage::Bytes::new(limit),
            count,
        )
        .map_err(Error::ResponseLayout)?;
        let (payload, extra) = match large {
            Some(pool) => (pool.bytes(), pool.slots() as usize),
            None => (0, 0),
        };
        let reqs = direct.bytes() + payload;
        let entries = flight + extra;
        let egress = egress::Config::shared(egress::Credit::new(
            egress::Entries::new(Field::EgressEntries.narrow(entries, u32::MAX)?),
            egress::Resident::new(Field::EgressResident.narrow(reqs, u32::MAX)?),
        ));
        let retain = Layout::try_framed(memory::RETENTION, bytes, conns, limit, 0)
            .map_err(Error::Retention)?;
        let admit = retain.admitted();
        let input = retain.ingress(Count::new(slots + peers));
        let used = input.try_resident(conns, limit).map_err(Error::Retention)?;
        let tape = parser.get() * storage::Storage::NODE_SIZE;
        let total = used.try_add(reqs).map_err(|error| Error::Limit {
            calc: Calc::ResidentAndRequest,
            error,
        })?;
        let total = total.try_add(tape).map_err(|error| Error::Limit {
            calc: Calc::TotalBytes,
            error,
        })?;
        Ok(Config {
            waiters: wait::Capacity::new(waits),
            parser,
            window: self.window,
            memory: MemoryBound {
                request_bytes: reqs,
                response_bytes: bytes,
                response_resident_bytes: admit,
                ingress: input,
                egress,
                resident_bytes: used,
                parse_tape_bytes: tape,
                total_bytes: total,
            },
            pool: direct,
            bulk: large,
            queue,
            arena,
        })
    }
}
