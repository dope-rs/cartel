use crate::{
    Port,
    client::{self, ops::scripts::Invocation},
    port::{
        self,
        app::{Root, reply::reject},
    },
    protocol::{
        self,
        parser::frame::{Pending, Plan, Step},
    },
};
use cartel_core::reply::order::Cutoff;
use dope::core::driver::{
    self, route,
    schedule::{app::Work, ready},
};
use dope::manifold::{
    app::receive,
    client::{
        close, conn,
        session::{
            self,
            response::{self, work},
        },
    },
    network::{
        conn::egress::{self, metadata::Queue},
        wire,
    },
};
use o3::{base::cell::region, buffer::resident};
use std::{mem, num, ops};

impl<'w, 'r: 'w, 's: 'r, 'd: 's, P, I, W, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    session::Parser<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    I: Invocation + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
    W: wire::Spec + 'd,
{
    fn received(
        &mut self,
        (step, cutoff): (Option<Step>, Cutoff),
        prefix: bool,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        state.received(step, prefix);
        let port = self.root.port();
        port.routes.received(id, cutoff, prefix, region, port);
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
        port.request_lane(conn.connection()).clear(
            work,
            driver.region_token(),
            &port.activity.dispatch,
        )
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
        self.root
            .port()
            .withdraw(id, client::Failure::from_close(reason), &mut regions.0);
    }

    type Observation = Self;
    type Codec = protocol::Codec<'s, 'd>;
    type Pending = Pending<'s, 'd>;

    fn codec(&self) -> &Self::Codec {
        &self.root.port().codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let port = self.root.port();
        let (source, parser, state, pending) = conn.parts();
        match consume::read(
            source, parser, state, pending, port, id, budget, close, driver, EXPECTED,
        ) {
            Ok(None) => conn.wait(None),
            Ok(Some(again)) => {
                let pending = conn.direct();
                if !again {
                    // SAFETY: read initialized the final idle slot on output backpressure.
                    unsafe { pending.assume_block() };
                }
                Ok(again)
            }
            Err(shortage) => {
                if matches!(shortage, storage::Error::Blocked)
                    && let Some(target) = port.routes.target(id)
                {
                    match parser.builder.wait(id, target) {
                        Ok(()) => {
                            *conn.direct() = response::raw::Pending::InputBlocked;
                            return Ok(false);
                        }
                        Err(cause) => port.activity.record_stop(port::Stop::ParserWait(cause)),
                    }
                }
                Err(receive::Failure::ParseCapacity)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let port = self.root.port();
        let (source, parser, state, _) = conn.parts();
        let failure = parser.eof(source.as_ref().len(), port.codec.frame);
        if let Some(failure) = failure {
            reject(port, failure, id, state, close, driver);
        }
        *conn.clear(&port.codec) = response::raw::Pending::default();
        Ok(true)
    }
}

use nodes::{Key, Node, Occupied, Pool, Vacant};
mod consume;
mod nodes;

pub mod capacity;
pub mod frame;
pub mod limit;
mod number;
mod state;
pub mod storage;

#[doc(hidden)]
pub const MAX_DEPTH: usize = 64;

type Kind = crate::value::Event<Span, u32>;

pub struct Parser<'a, 'd> {
    pub(in crate::protocol::parser) state: state::State,
    pub(crate) builder: storage::Builder<'a, 'd>,
}

impl<'a, 'd> Parser<'a, 'd> {
    pub(super) fn new(store: &'a storage::Storage<'d>) -> Self {
        Self {
            state: state::State::new(),
            builder: store.builder(),
        }
    }

    pub(super) fn reset(&mut self) {
        self.state.reset();
        self.builder.reset();
    }

    pub(crate) fn eof(
        &mut self,
        buffered: usize,
        frame: limit::Bound<limit::Frame>,
    ) -> Option<protocol::Failure> {
        let failure = num::NonZero::new(buffered).map(|actual| self.finish(actual, frame));
        self.reset();
        failure
    }

    pub(super) fn finish(
        &self,
        actual: num::NonZero<usize>,
        frame: limit::Bound<limit::Frame>,
    ) -> protocol::Failure {
        match frame.next(actual.get() - 1) {
            Ok(actual) => protocol::Failure::Invalid(self.state.finish(actual)),
            Err(error) => protocol::Failure::FrameCapacity(error),
        }
    }
}

const _: [(); 8] = [(); mem::size_of::<Span>()];
const _: [(); 8] = [(); mem::size_of::<Option<Span>>()];
/// A parser-validated byte range packed into one non-zero word.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Span(num::NonZero<u64>);

impl Span {
    const fn stored(self) -> u64 {
        self.0.get()
    }

    fn parts(self) -> (usize, usize) {
        let raw = self.0.get() - 1;
        (raw as u32 as usize, (raw >> 32) as u32 as usize)
    }

    fn range(self) -> ops::Range<usize> {
        let (start, end) = self.parts();
        start..end
    }
    pub(in crate::protocol::parser) const fn terminated(body: limit::Body) -> Self {
        let raw = if body.start() == body.stop() {
            0
        } else {
            body.raw().get()
        };
        // SAFETY: Body admits trailing CRLF within the frame bound; its packed
        // range cannot be u64::MAX. Empty ranges use the canonical [0, 0].
        Self(unsafe { num::NonZero::new_unchecked(raw + 1) })
    }

    pub(in crate::protocol::parser) const fn from_stored(stored: u64) -> Self {
        // SAFETY: only unchanged span nodes are decoded here. Typed numeric
        // nodes are consumed exclusively as their validated float payload.
        Self(unsafe { num::NonZero::new_unchecked(stored) })
    }
}
