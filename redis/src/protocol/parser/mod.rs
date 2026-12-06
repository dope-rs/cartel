use crate::{
    Port,
    client::ops::scripts::Invocation,
    port::{
        self,
        app::{Root, reply::reject},
        routes::Closing,
    },
    protocol::{
        self,
        parser::frame::{Plan, Step},
    },
};
use cartel_core::reply::order::Cutoff;
use dope::core::driver::{self, route, schedule::app::Work};
use dope::manifold::{
    app::receive,
    client::{
        Destination, close, conn,
        session::{
            self,
            response::{self, work},
        },
    },
    network::{conn::egress, wire},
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
        let cause = match reason {
            close::Reason::Remote => Closing::Remote,
            _ => Closing::Native,
        };
        self.root.port().withdraw(id, cause, &mut regions.0);
    }

    type Observation = Self;
    type Codec = protocol::Codec<'s, 'd>;
    type Pending = frame::raw::Pending<'s, 'd>;

    fn codec(&self) -> &Self::Codec {
        &self.root.port().codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, route::KeyTag<ID>>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let id = output.id();
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let port = self.root.port();
        match sealed::read(conn.parts(), port, id, budget, close, driver, EXPECTED) {
            Ok(None) => conn.wait(None),
            Ok(Some(again)) => {
                conn.direct();
                Ok(again)
            }
            Err(shortage) => {
                if matches!(shortage, storage::Error::Blocked)
                    && let Some(target) = port.routes.target(id)
                {
                    let (_, parser, _, _) = conn.parts();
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
        output: Destination<'_, 'd, Self::Send, route::KeyTag<ID>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let port = self.root.port();
        let (source, parser, state, _) = conn.parts();
        let failure = parser.eof(source.as_ref().len(), port.codec.frame);
        if let Some(failure) = failure {
            reject(port, failure, output.id(), state, close, driver);
        }
        *conn.clear(&port.codec) = response::raw::Pending::default();
        Ok(true)
    }
}

use storage::sealed::{
    Key, Node, Occupied, Pool, Vacant,
    tape::{Cursor, Tape},
};
mod sealed;

pub mod capacity;
pub mod frame;
pub mod limit;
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
/// A parser-validated byte range. Empty fields use the empty frame prefix.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Span(u64);

impl Span {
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

    pub(in crate::protocol::parser) const fn terminated(body: limit::Body) -> Self {
        Self(if body.start() == body.stop() {
            0
        } else {
            body.raw().get()
        })
    }
}
