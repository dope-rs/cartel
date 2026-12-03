use o3::{
    base::time::Positive,
    buffer::{hold::limits::Bound, pool},
    depot::queue::pool::fair,
};
mod error;
mod limits;
use std::time;

use cartel_core::{
    memory::{self, Ingress, Layout},
    reply::layout,
};
use dope::core::executor::task::wait;
use dope::net::link::egress;
pub use error::Error;
use limits::Limits;
use parser::{capacity, limit};

use crate::protocol::parser::{self, storage};
use dope_fiber::reply::usage;
pub const DEFAULT_BACKOFF: time::Duration = time::Duration::from_millis(500);
pub const DEFAULT_BACKOFF_MAXIMUM: time::Duration = time::Duration::from_secs(512);
pub const MAX_FRAME_CAPACITY: usize = 16 * 1024 * 1024;
const DEFAULT_WINDOW: Positive = Positive::from_secs::<30>();
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Config {
    caps: Limits,
    pub(crate) window: Positive,
    memory: MemoryBound,
    pool: pool::Layout,
    bulk: Option<pool::Layout>,
    queue: fair::Plan,
    arena: layout::Layout<true>,
    egress: egress::Config,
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
        if self.entries == 0 {
            return Err(Error::Zero(Field::BulkEntry));
        }
        if self.frame_bytes == 0 {
            return Err(Error::Zero(Field::BulkFrame));
        }
        if self.frame_bytes <= base {
            return Err(Error::NotGreater {
                field: Field::BulkFrame,
                actual: self.frame_bytes,
                base,
            });
        }
        if self.frame_bytes > MAX_FRAME_CAPACITY {
            return Err(Error::Above {
                field: Field::BulkFrame,
                actual: self.frame_bytes,
                maximum: MAX_FRAME_CAPACITY,
            });
        }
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

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Calc {
    ParserLaneValues,
    ParserValues,
    TotalRequestBytes,
    EgressEntries,
    ResponseOwners,
    ParseTapeBytes,
    ResidentAndRequest,
    TotalBytes,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Op {
    Add,
    Mul,
}

impl Config {
    pub const fn connections(&self) -> usize {
        self.caps.parser.connections()
    }

    pub const fn waiters(&self) -> wait::Capacity {
        self.caps.waiters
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

    pub(crate) const fn egress(&self) -> egress::Config {
        self.egress
    }

    pub const fn queue(&self) -> fair::Plan {
        self.queue
    }

    pub const fn parser(&self) -> capacity::Capacity {
        self.caps.parser
    }

    pub const fn max_frame(&self) -> limit::Bound<limit::Frame> {
        self.caps.frame
    }

    pub const fn frame_values(&self) -> limit::Bound<limit::Value> {
        self.caps.values
    }

    pub const fn memory_bound(&self) -> MemoryBound {
        self.memory
    }

    pub(crate) const fn arena(&self) -> layout::Layout<true> {
        self.arena
    }
}

pub struct Builder {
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
        let window = self.window;
        let policy = memory::RETENTION;
        let bulk = self.bulk;
        let lanes = self.parser_lanes;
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
        if conns == 0 {
            return Err(Error::Zero(Field::Connection));
        }
        let lanes = lanes.unwrap_or(conns.min(4));
        if lanes == 0 {
            return Err(Error::Zero(Field::ParserLane));
        }
        if lanes > conns {
            return Err(Error::Above {
                field: Field::ParserLane,
                actual: lanes,
                maximum: conns,
            });
        }
        if waits == 0 {
            return Err(Error::Zero(Field::Waiter));
        }
        let max = usize::MAX / 4 + 1;
        if waits > max {
            return Err(Error::Above {
                field: Field::Waiter,
                actual: waits,
                maximum: max,
            });
        }
        if flight == 0 {
            return Err(Error::Zero(Field::Inflight));
        }
        if req == 0 {
            return Err(Error::Zero(Field::RequestFrame));
        }
        if bytes == 0 {
            return Err(Error::Zero(Field::Response));
        }
        if vals == 0 {
            return Err(Error::Zero(Field::ResponseValue));
        }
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
        if frame > bytes {
            return Err(Error::Above {
                field: Field::ResponseFrame,
                actual: frame,
                maximum: bytes,
            });
        }
        if nodes > vals {
            return Err(Error::Above {
                field: Field::ResponseFrameValue,
                actual: nodes,
                maximum: vals,
            });
        }
        if frame > MAX_FRAME_CAPACITY {
            return Err(Error::Above {
                field: Field::ResponseFrame,
                actual: frame,
                maximum: MAX_FRAME_CAPACITY,
            });
        }
        let frame = match limit::Bound::<limit::Frame>::try_new(frame) {
            Ok(frame) => frame,
            Err(limit::Invalid::Zero) => return Err(Error::Zero(Field::ResponseFrame)),
            Err(limit::Invalid::Above { actual, maximum }) => {
                return Err(Error::Above {
                    field: Field::ResponseFrame,
                    actual,
                    maximum,
                });
            }
        };
        let limit = frame.get();
        let max = u32::MAX as usize;
        for (field, actual, limit) in [
            (Field::Connection, conns, max),
            (Field::Inflight, flight, max / 2),
            (Field::RequestFrame, req, max),
            (Field::ResponseValue, vals, max),
        ] {
            if actual > limit {
                return Err(Error::Above {
                    field,
                    actual,
                    maximum: limit,
                });
            }
        }
        let nodes = match limit::Bound::<limit::Value>::try_new(nodes) {
            Ok(nodes) => nodes,
            Err(limit::Invalid::Zero) => return Err(Error::Zero(Field::ResponseFrameValue)),
            Err(limit::Invalid::Above { actual, maximum }) => {
                return Err(Error::Above {
                    field: Field::ResponseFrameValue,
                    actual,
                    maximum,
                });
            }
        };
        let count = nodes.get();
        let parser =
            match capacity::Capacity::try_with(conns, lanes, nodes.consumed(), vals, flight) {
                Ok(capacity) => capacity,
                Err(capacity::Error::Lanes {
                    connections: left,
                    values: right,
                }) => {
                    return Err(Error::Overflow {
                        calc: Calc::ParserLaneValues,
                        op: Op::Mul,
                        left,
                        right,
                    });
                }
                Err(capacity::Error::Total {
                    lanes: left,
                    retained: right,
                }) => {
                    return Err(Error::Overflow {
                        calc: Calc::ParserValues,
                        op: Op::Add,
                        left,
                        right,
                    });
                }
                Err(capacity::Error::Above { actual, maximum }) => {
                    return Err(Error::Above {
                        field: Field::ParserValue,
                        actual,
                        maximum,
                    });
                }
            };
        let parse = parser.get();
        let direct = pool::Layout::new(flight, req).map_err(Error::RequestPool)?;
        let large = bulk.map(|bulk| bulk.layout(req)).transpose()?;
        let queue = fair::Plan::new(flight, conns).map_err(Error::RequestQueue)?;
        let arena = layout::Layout::one(
            layout::Lanes::new(conns),
            layout::Entries::new(flight),
            usage::Bytes::new(bytes),
            usage::Values::new(vals),
            usage::Bytes::new(limit),
            usage::Values::new(count),
        )
        .map_err(Error::ResponseLayout)?;
        let fixed = direct.bytes();
        let extra = large.map_or(0, pool::Layout::bytes);
        let reqs = fixed.checked_add(extra).ok_or(Error::Overflow {
            calc: Calc::TotalRequestBytes,
            op: Op::Add,
            left: fixed,
            right: extra,
        })?;
        let entries = flight
            .checked_add(bulk.map_or(0, |bulk| bulk.entries))
            .ok_or(Error::Overflow {
                calc: Calc::EgressEntries,
                op: Op::Add,
                left: flight,
                right: bulk.map_or(0, |bulk| bulk.entries),
            })?;
        let entries = u32::try_from(entries).map_err(|_| Error::Above {
            field: Field::EgressEntries,
            actual: entries,
            maximum: u32::MAX as usize,
        })?;
        let resident = u32::try_from(reqs).map_err(|_| Error::Above {
            field: Field::EgressResident,
            actual: reqs,
            maximum: u32::MAX as usize,
        })?;
        let egress = egress::Config::shared(egress::Credit::new(
            egress::Entries::new(entries),
            egress::Resident::new(resident),
        ));
        let retain =
            Layout::try_framed(policy, bytes, conns, limit, 0).map_err(Error::Retention)?;
        let admit = retain.admitted();
        let owners = flight.checked_add(conns).ok_or(Error::Overflow {
            calc: Calc::ResponseOwners,
            op: Op::Add,
            left: flight,
            right: conns,
        })?;
        use o3::depot::capacity::Count;
        let owners = Count::try_from(owners).map_err(Error::Owners)?;
        let input = retain.ingress(owners);
        let used = input.try_resident(conns, limit).map_err(Error::Retention)?;
        let tape = parse
            .checked_mul(storage::Storage::NODE_SIZE)
            .ok_or(Error::Overflow {
                calc: Calc::ParseTapeBytes,
                op: Op::Mul,
                left: parse,
                right: storage::Storage::NODE_SIZE,
            })?;
        let total = used.try_add(reqs).map_err(|error| Error::Limit {
            calc: Calc::ResidentAndRequest,
            error,
        })?;
        let total = total.try_add(tape).map_err(|error| Error::Limit {
            calc: Calc::TotalBytes,
            error,
        })?;
        Ok(Config {
            caps: Limits {
                waiters: wait::Capacity::new(waits),
                parser,
                frame,
                values: nodes,
            },
            window,
            memory: MemoryBound {
                request_bytes: reqs,
                response_bytes: bytes,
                response_resident_bytes: admit,
                ingress: input,
                resident_bytes: used,
                parse_tape_bytes: tape,
                total_bytes: total,
            },
            pool: direct,
            bulk: large,
            queue,
            arena,
            egress,
        })
    }
}
