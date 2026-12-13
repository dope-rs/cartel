use crate::{
    Port,
    client::ops::scripts::Initial,
    port::{
        app::{Root, reply::reject},
        routes::Closing,
    },
    protocol::{
        self,
        parser::frame::{Plan, Step, record},
    },
};
use dope::core::driver::{self, route, schedule::app::Work};
use dope::manifold::{
    app::receive,
    client::{
        Destination, close, conn,
        session::{
            self,
            codec::storage::{Access, Edit},
            response::{self, work},
        },
    },
    network::{conn::egress, wire},
};
use o3::{base::cell::region, buffer::resident, depot::queue::indexed::fifo};
use std::{mem, num, ops};

impl<'w, 'r: 'w, 's: 'r, 'd: 's, P, I, W, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    session::Parser<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    I: Initial + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
    W: wire::Spec + 'd,
{
    fn received<const FRESH: bool>(
        &mut self,
        receipt: (Option<Step>, protocol::Cutoff<'d, ID>),
        prefix: bool,
        _: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        sealed::received::<W, FRESH, ID>(state, receipt, prefix, region);
    }

    fn clear_send(
        &mut self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let port = self.root.port();
        let Some((conn, _)) = port.routes.bound(id) else {
            return egress::Cleared::Done;
        };
        port.request_lane(conn.key)
            .clear(work, driver.region_token(), &port.activity.dispatch)
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let cause = match reason {
            close::Reason::Remote => Closing::Remote,
            _ => Closing::Native,
        };
        self.root.port().withdraw(id, cause, &mut regions.0);
    }

    type Observation = Self;
    type Codec = protocol::Codec<'s, 'd>;
    type Pending = record::Pending<'s, 'd>;

    const DRIVER_ADMISSION: bool = true;

    fn codec(&self) -> &Self::Codec {
        &self.root.port().codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, route::KeyTag<ID>>,
        budget: &resident::Budget<'d, <route::KeyTag<ID> as route::Identity>::Path>,
        _: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let id = output.id();
        let port = self.root.port();
        match sealed::read(conn.parts(), port, id, budget, close, driver, EXPECTED)? {
            None => conn.preserve(),
            Some(again) => {
                conn.direct();
                Ok(again)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, route::KeyTag<ID>>,
        _: &resident::Budget<'d, <route::KeyTag<ID> as route::Identity>::Path>,
        _: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let port = self.root.port();
        let (parser, _, state, _) = conn.parts();
        let failure = parser.source.as_ref().len().checked_sub(1).map(|last| {
            match port.codec.frame.next(last as u64) {
                Ok(actual) => protocol::Failure::Invalid(parser.state.finish(actual)),
                Err(cause) => protocol::Failure::FrameCapacity(cause),
            }
        });
        parser.reset();
        if let Some(failure) = failure {
            use conn::{ClosePhase, CloseStatus};
            let report = match close.status() {
                CloseStatus::Open
                | CloseStatus::Closing(
                    ClosePhase::Withdrawing | ClosePhase::Requested | ClosePhase::Quarantining,
                    _,
                ) => true,
                CloseStatus::Closing(ClosePhase::Retiring, rule) => {
                    matches!(rule.reason(), close::Reason::Remote)
                }
                _ => false,
            };
            if report {
                reject(port, failure, output.id(), state, close, driver);
            }
        }
        *conn.clear(&port.codec) = response::Pending::default();
        Ok(true)
    }
}

use storage::sealed::{
    Node, Tag,
    tape::{pop, skip},
};

type Tape<'s, P = ()> = fifo::raw::Chain<'s, Tag, u64, P>;
type Cursor<'a, 's, P = (), S = u32> = fifo::raw::Cursor<'a, 's, Tag, u64, P, S>;
type Walk<'r, 'a, 's, P, M = ()> = fifo::raw::Walk<'a, M, &'r mut Cursor<'a, 's, P>>;
mod sealed;

pub mod capacity;
pub mod frame;
pub mod limit;
mod state;
pub mod storage;

#[doc(hidden)]
pub const MAX_DEPTH: usize = 64;

type Kind<B = Span, A = u32> = crate::value::Event<B, A>;

trait Source<B, A> {
    fn bytes(self, span: Span) -> B;
    fn group(self, len: u32) -> A;
}

impl<'a> Source<&'a [u8], usize> for &'a [u8] {
    fn bytes(self, span: Span) -> &'a [u8] {
        let Some(bytes) = self.get(span.range()) else {
            unreachable!("range")
        };
        bytes
    }

    fn group(self, len: u32) -> usize {
        len as usize
    }
}

impl Source<Span, u32> for () {
    fn bytes(self, span: Span) -> Span {
        span
    }

    fn group(self, len: u32) -> u32 {
        len
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    Reply,
    Subscribe,
    Push,
}

pub struct Parser<'a, 'd, S> {
    source: S,
    state: state::State,
    builder: storage::Builder<'a, 'd>,
}

impl<S> Access<S> for Parser<'_, '_, S> {
    fn source(&self) -> &S {
        &self.source
    }

    fn edit(&mut self) -> Edit<'_, S> {
        Edit::new(&mut self.source)
    }
}

impl<'a, 'd, S> Parser<'a, 'd, S> {
    pub(super) fn new(source: S, store: &'a storage::Storage<'d>) -> Self {
        Self {
            source,
            state: state::State::default(),
            builder: store.builder(),
        }
    }

    fn reset(&mut self) {
        self.state = state::State::default();
        self.builder.reset();
    }
}

const _: [(); 8] = [(); mem::size_of::<Span>()];
/// A parser-validated byte range. Empty fields use the empty frame prefix.
#[derive(Clone, Copy, Default)]
#[repr(transparent)]
pub(crate) struct Span(u64);

impl Span {
    const NIL: u64 = Self::extent(1, 0).0;

    fn parts(self) -> (u32, u32) {
        (self.0 as u32, (self.0 >> 32) as u32)
    }

    fn range(self) -> ops::Range<usize> {
        let (start, end) = self.parts();
        start as usize..end as usize
    }

    fn nonempty(self) -> Option<(u32, num::NonZero<u32>)> {
        let (start, end) = self.parts();
        Some((start, num::NonZero::new(end - start)?))
    }

    fn terminated(body: limit::Body, retained: &mut Self) -> Self {
        let (start, stop) = (body.start(), body.stop());
        if start == stop {
            return Self(0);
        }
        let span = Self::extent(start, stop);
        *retained = span;
        span
    }

    const fn extent(start: u32, stop: u32) -> Self {
        Self(((stop as u64) << 32) | start as u64)
    }
}
