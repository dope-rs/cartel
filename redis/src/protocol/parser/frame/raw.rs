use o3::buffer::storage::Shared;
use super::{Array, Stored};
use crate::value::{
    list::{bulks, coords, pair},
    reply, scalar,
};
use crate::{
    Port,
    client::{
        self,
        logic::{Root, init, reply as response_reply},
        ops::scripts::Invocation,
        settings::init::{Plan, Step},
    },
    port::{self, schedule},
    protocol::{
        self, Failure, Phase,
        parser::{self, limit, number, state::Mode, storage},
    },
    value,
};
use cartel_core::reply::retain;
use cartel_core::reply::{
    order::{self, Cutoff},
    usage,
};
use dope::{
    core::{driver, driver::route, io::transfer},
    manifold::{
        app::receive,
        client::{
            close::{self, Request as _},
            conn,
            session::{self, response},
        },
        network::{connection::egress, wire},
    },
};
use o3::buffer::{self, hold, resident};
use o3::mem::{Rejected, slot};
use std::{iter, marker, mem, ops::ControlFlow, str};
use std::{mem::MaybeUninit, ptr};

pub(super) fn bytes(frame: &[u8], span: parser::Span) -> &[u8] {
    // SAFETY: each private caller uses its original immutable frame and span.
    unsafe { frame.get_unchecked(span.range()) }
}

pub(super) fn project<'d>(
    mut frame: Shared<resident::State<'d>>,
    span: parser::Span,
) -> Shared<resident::State<'d>> {
    // SAFETY: each private caller consumes the frame which admitted this span.
    buffer::raw::Store::project(unsafe {
        buffer::raw::Input::from_parts(&mut frame, span.range())
    });
    frame
}

impl parser::Span {
    pub(in crate::protocol::parser) const fn terminated(body: parser::limit::Body) -> Self {
        let raw = if body.start() == body.stop() {
            0
        } else {
            body.raw().get()
        };
        // SAFETY: Body admits trailing CRLF within the frame bound; its packed
        // range cannot be u64::MAX. Empty ranges use the canonical [0, 0].
        Self(unsafe { std::num::NonZero::new_unchecked(raw + 1) })
    }

    pub(in crate::protocol::parser) const fn from_stored(stored: u64) -> Self {
        // SAFETY: only unchanged span nodes are decoded here. Typed numeric
        // nodes are consumed exclusively as their validated float payload.
        Self(unsafe { std::num::NonZero::new_unchecked(stored) })
    }
}

impl<K> storage::Cursor<K> {
    pub(in crate::protocol::parser) fn pop(
        &mut self,
    ) -> Option<&mut parser::Key<parser::Occupied>> {
        let remaining = std::num::NonZero::new(self.remaining)?;
        self.remaining = remaining.get() - 1;
        // SAFETY: positive remaining is created only with a real key from this
        // owner's validated child chain. Empty cursors have remaining zero.
        Some(unsafe { self.next.assume_init_mut() })
    }
}

impl<'a> storage::Tape<'a> {
    pub(in crate::protocol::parser) fn read(
        &self,
        key: parser::Key<parser::Occupied>,
    ) -> parser::Node {
        // SAFETY: every key comes from this same nonempty child chain; empty
        // cursors cannot yield a key, so their uninitialized pool is never read.
        unsafe { self.pool.assume_init() }.node(key).get()
    }

    pub(in crate::protocol::parser) fn write(
        &self,
        key: parser::Key<parser::Occupied>,
        node: parser::Node,
    ) {
        // SAFETY: validated numeric children keep their same chain and key.
        unsafe { self.pool.assume_init() }.node(key).set(node);
    }
}

impl Drop for storage::Tape<'_> {
    fn drop(&mut self) {
        if let Some(tail) = self.tail {
            // SAFETY: a stored tail is minted only with this initialized pool.
            unsafe { self.pool.assume_init() }.release(Some(tail));
        }
    }
}

pub struct Pending<'s, 'd> {
    root: parser::Kind,
    frame: MaybeUninit<Shared<resident::State<'d>>>,
    tail: Option<parser::Key<parser::Occupied>>,
    extent: u32,
    amount: usage::Counted,
    storage: &'s storage::Storage<'d>,
}

impl storage::Storage<'_> {
    unsafe fn discard(
        &self,
        root: parser::Kind,
        frame: &mut MaybeUninit<Shared<resident::State<'_>>>,
        tail: &mut Option<parser::Key<parser::Occupied>>,
        extent: u32,
    ) {
        match root {
            parser::Kind::Status(span) | parser::Kind::Bulk(span) | parser::Kind::Error(span) => {
                if span.parts().1 != 0 {
                    // SAFETY: this root retained its nonempty payload once.
                    unsafe { frame.assume_init_drop() };
                }
            }
            parser::Kind::Array(len) => {
                if extent != 0 {
                    // SAFETY: the original child extent retained this frame.
                    unsafe { frame.assume_init_drop() };
                }
                if len != 0 {
                    self.tapes.release(tail.take());
                }
            }
            parser::Kind::Nil | parser::Kind::Ok | parser::Kind::Integer(_) => {}
        }
    }
}

impl Drop for Pending<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: only completed retention installs Pending. Publication
        // consumes these same fields and ends the parent before another Drop.
        unsafe {
            self.storage
                .discard(self.root, &mut self.frame, &mut self.tail, self.extent)
        };
        if matches!(self.root, parser::Kind::Array(len) if len != 0) {
            self.storage.release();
        }
    }
}

impl<'s, 'd, const ID: u8> Port<'s, 'd, ID> {
    unsafe fn publish_reply(
        &self,
        root: parser::Kind,
        frame: &mut MaybeUninit<Shared<resident::State<'d>>>,
        tail: &mut Option<parser::Key<parser::Occupied>>,
        extent: u32,
        amount: usage::Counted,
        storage: &'s storage::Storage<'d>,
        token: conn::Id<'d, route::KeyTag<ID>>,
        state: &crate::protocol::ConnState,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> bool {
        let Some((conn, frontier)) = self.routes.bound(token) else {
            self.fail_reply(
                client::Failure::UnexpectedResponse,
                token,
                state,
                close,
                driver,
            );
            unsafe { storage.discard(root, frame, tail, extent) };
            return true;
        };
        if frontier.is_some_and(|[first, _]| first.is_empty()) {
            self.fail_reply(
                client::Failure::ResponseFront(order::Front::Empty),
                token,
                state,
                close,
                driver,
            );
            unsafe { storage.discard(root, frame, tail, extent) };
            return true;
        }
        let reps = self.lane(conn.connection());
        let failure = 'publication: {
            let region = driver.region_token();
            let selected = reps.select(region);
            // SAFETY: both frontiers were observed from this Port's original arena.
            let last =
                unsafe { selected.is_cutoff(frontier.map_or(Cutoff::EMPTY, |[_, last]| last)) };
            match selected.input() {
                Ok(target) => {
                    let mut held = match target.reserve(amount) {
                        Ok(held) => held,
                        Err(usage::Acquire::Backpressure(_)) => return false,
                        Err(usage::Acquire::Capacity(cause)) => {
                            break 'publication client::Failure::ResponseCapacity(cause);
                        }
                    };
                    // SAFETY: both concrete callers lend the same completed fields
                    // and original Counted amount. No failure follows first write.
                    held.get_mut().write(match root {
                        parser::Kind::Nil => value::Event::Nil,
                        parser::Kind::Ok => value::Event::Ok,
                        parser::Kind::Integer(value) => value::Event::Integer(value),
                        parser::Kind::Status(span) => {
                            value::Event::Status(if span.parts().1 == 0 {
                                Shared::<resident::State<'_>>::default()
                            } else {
                                unsafe { frame.assume_init_read() }
                            })
                        }
                        parser::Kind::Bulk(span) => value::Event::Bulk(if span.parts().1 == 0 {
                            Shared::<resident::State<'_>>::default()
                        } else {
                            unsafe { frame.assume_init_read() }
                        }),
                        parser::Kind::Error(span) => value::Event::Error(if span.parts().1 == 0 {
                            Shared::<resident::State<'_>>::default()
                        } else {
                            unsafe { frame.assume_init_read() }
                        }),
                        parser::Kind::Array(len) => value::Event::Array(Array {
                            frame: if extent == 0 {
                                Shared::<resident::State<'_>>::default()
                            } else {
                                unsafe { frame.assume_init_read() }
                            },
                            nodes: storage::Tape {
                                pool: MaybeUninit::new(&storage.tapes),
                                tail: tail.take(),
                                len: amount.values().get() - 1,
                            },
                            len,
                        }),
                    });
                    unsafe { held.assume_init() };
                }
                Err(order::Front::Detached) => {
                    unsafe { storage.discard(root, frame, tail, extent) };
                }
                Err(front) => break 'publication client::Failure::ResponseFront(front),
            }
            let depth = reps.complete(region);
            self.activity.wake_send();
            let shared = conn.published(token, last);
            if shared
                && matches!(
                    schedule::publish(&conn, depth, self.request_lane(conn.connection()), region),
                    schedule::Link::Added
                )
            {
                self.activity.wake_lease();
            }
            return true;
        };
        self.fail_reply(failure, token, state, close, driver);
        unsafe { storage.discard(root, frame, tail, extent) };
        true
    }
}

impl<'w, 'r: 'w, 's: 'r, 'd: 's, P, I, W, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    session::Parser<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    I: Invocation + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
    W: wire::Spec + 'd,
{
    type Codec = protocol::Codec<'s, 'd>;
    type Pending = Pending<'s, 'd>;

    fn codec(&self) -> &Self::Codec {
        &self.root.port().codec
    }

    fn decode<A: response::work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let port = self.root.port();
        let (source, parser, state, _) = conn.parts();
        let origin = &*source;
        let bytes: &[u8] = origin.as_ref();
        if parser.state.mode.cursor() > bytes.len() || parser.state.scan > bytes.len() {
            parser.reset();
        }
        let builder = &mut parser.builder;
        let grammar = &mut parser.state;
        let byte_max = port.codec.frame;
        let node_max = port.codec.values;
        let (count, root, values) = 'parsed: {
            let shortage = 'storage: {
                let (failure, count) = loop {
                    match grammar.mode {
                        mode @ (Mode::Start | Mode::Marker(_)) => {
                            let cursor = mode.cursor();
                            let Some(marker) = bytes.get(cursor) else {
                                grammar.mode = mode;
                                conn.direct();
                                return conn.wait(None);
                            };
                            let end = match byte_max.next(cursor) {
                                Ok(end) => end,
                                Err(error) => {
                                    break (Failure::FrameCapacity(error), byte_max.consumed());
                                }
                            };
                            let slot = match node_max.next(builder.len) {
                                Ok(slot) => slot,
                                Err(error) => {
                                    break (Failure::ValueCapacity(error), end.consumed());
                                }
                            };
                            let kind = match *marker {
                                b'+' => protocol::Line::Status,
                                b'-' => protocol::Line::Server,
                                b':' => protocol::Line::Integer,
                                b'$' => protocol::Line::Bulk,
                                b'*' => protocol::Line::Array,
                                marker => {
                                    let error = protocol::Error::Marker {
                                        offset: end.count().get() - 1,
                                        actual: marker,
                                    };
                                    break (Failure::Invalid(error), end.consumed());
                                }
                            };
                            grammar.scan = end.get();
                            grammar.mode.line(kind, end, slot);
                        }
                        Mode::Line { kind, pending } => {
                            let line =
                                match limit::Line::find(bytes, pending.start, grammar.scan, kind) {
                                    Ok(Some(line)) => line,
                                    Ok(None) => {
                                        if let Err(error) = byte_max.check(bytes.len()) {
                                            break (
                                                Failure::FrameCapacity(error),
                                                byte_max.consumed(),
                                            );
                                        }
                                        grammar.scan =
                                            bytes.len().saturating_sub(1).max(pending.start.get());
                                        grammar.mode = Mode::Line { kind, pending };
                                        conn.direct();
                                        return conn.wait(None);
                                    }
                                    Err((offset, expected, actual)) => {
                                        let end = match byte_max.next(offset) {
                                            Ok(end) => end,
                                            Err(error) => {
                                                break (
                                                    Failure::FrameCapacity(error),
                                                    byte_max.consumed(),
                                                );
                                            }
                                        };
                                        let error = protocol::Error::Terminator {
                                            offset: end.count().get() - 1,
                                            expected,
                                            actual,
                                        };
                                        break (Failure::Invalid(error), end.consumed());
                                    }
                                };
                            let (end, body) = match byte_max.line(line) {
                                Ok(found) => found,
                                Err(error) => {
                                    break (Failure::FrameCapacity(error), byte_max.consumed());
                                }
                            };
                            let slot = pending.slot;
                            let line = line.value();
                            let value = match kind {
                                protocol::Line::Status => {
                                    if line == b"OK" {
                                        parser::Kind::Ok
                                    } else {
                                        let span = parser::Span::terminated(body);
                                        parser::Kind::Status(span)
                                    }
                                }
                                protocol::Line::Server => {
                                    let span = parser::Span::terminated(body);
                                    parser::Kind::Error(span)
                                }
                                protocol::Line::Integer => {
                                    let integer = match number::Number::new(line, body).signed() {
                                        Ok(integer) => integer,
                                        Err(cause) => {
                                            let error =
                                                protocol::Error::Number { line: kind, cause };
                                            break (Failure::Invalid(error), end.consumed());
                                        }
                                    };
                                    parser::Kind::Integer(integer)
                                }
                                protocol::Line::Bulk => {
                                    let length = match number::Number::new(line, body)
                                        .length(protocol::Line::Bulk)
                                    {
                                        Ok(length) => length,
                                        Err(error) => {
                                            break (Failure::Invalid(error), end.consumed());
                                        }
                                    };
                                    match length {
                                        number::Length::Nil => parser::Kind::Nil,
                                        number::Length::Count(length) => {
                                            let finish = match byte_max.body(end, length) {
                                                Ok(finish) => finish,
                                                Err(error) => {
                                                    break (
                                                        Failure::FrameCapacity(error),
                                                        end.consumed(),
                                                    );
                                                }
                                            };
                                            grammar.mode.bulk(finish, slot);
                                            continue;
                                        }
                                    }
                                }
                                protocol::Line::Array => {
                                    let count = match number::Number::new(line, body)
                                        .length(protocol::Line::Array)
                                    {
                                        Ok(count) => count,
                                        Err(error) => {
                                            break (Failure::Invalid(error), end.consumed());
                                        }
                                    };
                                    match count {
                                        number::Length::Nil => parser::Kind::Nil,
                                        number::Length::Count(count) => {
                                            let count = match node_max.array(slot, count) {
                                                Ok(count) => count,
                                                Err(error) => {
                                                    break (
                                                        Failure::ValueCapacity(error),
                                                        end.consumed(),
                                                    );
                                                }
                                            };
                                            let nested = match count.nonzero() {
                                                Some(declared) => match grammar.left.vacancy() {
                                                    Some(vacant) => Some((vacant, declared)),
                                                    None => {
                                                        let error = protocol::Error::Depth {
                                                            actual: limit::OVER_DEPTH,
                                                            maximum: limit::DEPTH,
                                                            declared,
                                                        };
                                                        break (
                                                            Failure::Invalid(error),
                                                            end.consumed(),
                                                        );
                                                    }
                                                },
                                                None => None,
                                            };
                                            let value = parser::Kind::Array(count.get());
                                            match builder.try_push(slot, value) {
                                                Ok(()) => {}
                                                Err(error) => break 'storage error,
                                            }
                                            let Some((vacant, left)) = nested else {
                                                if grammar.finish_value(end) {
                                                    break 'parsed (
                                                        end.consumed(),
                                                        if builder.declared == 0 {
                                                            value
                                                        } else {
                                                            parser::Kind::Array(builder.declared)
                                                        },
                                                        slot,
                                                    );
                                                }
                                                continue;
                                            };
                                            vacant.insert(left);
                                            grammar.mode = Mode::Marker(end);
                                            continue;
                                        }
                                    }
                                }
                            };
                            match builder.try_push(slot, value) {
                                Ok(()) => {}
                                Err(error) => break 'storage error,
                            }
                            if grammar.finish_value(end) {
                                break 'parsed (
                                    end.consumed(),
                                    if builder.declared == 0 {
                                        value
                                    } else {
                                        parser::Kind::Array(builder.declared)
                                    },
                                    slot,
                                );
                            }
                        }
                        Mode::Bulk { end, slot } => {
                            let offset = end.stop();
                            let Some(&[cr, lf]) = bytes.get(offset as usize..end.get()) else {
                                grammar.mode.bulk(end, slot);
                                conn.direct();
                                return conn.wait(None);
                            };
                            if cr != b'\r' || lf != b'\n' {
                                let (offset, expected, actual) = if cr != b'\r' {
                                    (offset, b'\r', cr)
                                } else {
                                    (offset + 1, b'\n', lf)
                                };
                                let error = protocol::Error::Terminator {
                                    offset,
                                    expected,
                                    actual,
                                };
                                break (Failure::Invalid(error), end.consumed());
                            }
                            let value = parser::Kind::Bulk(parser::Span::terminated(end));
                            match builder.try_push(slot, value) {
                                Ok(()) => {}
                                Err(error) => break 'storage error,
                            }
                            if grammar.finish_value(end.end()) {
                                break 'parsed (
                                    end.consumed(),
                                    if builder.declared == 0 {
                                        value
                                    } else {
                                        parser::Kind::Array(builder.declared)
                                    },
                                    slot,
                                );
                            }
                        }
                    }
                };

                parser.reset();
                response_reply::reject(port, failure, id, state, close, driver);
                // SAFETY: all grammar failure counts are within this unchanged
                // observed input and the admitted frame/MAX bound.
                unsafe {
                    buffer::raw::Input::from(source).prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                }
                .commit();
                conn.direct();
                return Ok(true);
            };
            if matches!(shortage, storage::Error::Blocked) {
                if let Some(target) = port.routes.target(id) {
                    match builder.wait(id, target) {
                        Ok(()) => {
                            *conn.direct() = response::flow::Pending::InputBlocked;
                            return Ok(false);
                        }
                        Err(cause) => port.activity.record_stop(port::Stop::ParserWait(cause)),
                    }
                }
            }
            conn.direct();
            return Err(receive::Failure::ParseCapacity);
        };

        let storage = builder.storage;
        builder.phase = storage::Phase::Idle;
        let mut tail = builder.tail.take();
        let extent = builder.retained;
        builder.len = 0;
        builder.declared = 0;
        builder.retained = 0;
        grammar.reset();
        if response_reply::accepts_frame(&close.status()) {
            match state.phase() {
                Phase::Init(step) => {
                    'response: {
                        let kind = match root {
                            parser::Kind::Integer(actual) if COUNT != 0 && step == Step::Eval => {
                                if actual != EXPECTED {
                                    init::fail(
                                        port,
                                        client::Failure::InitReply(crate::init::Mismatch {
                                            expected: EXPECTED,
                                            actual,
                                        }),
                                        id,
                                        close,
                                        driver,
                                    );
                                } else {
                                    state.advance_init(step);
                                }
                                break 'response;
                            }
                            parser::Kind::Ok if COUNT == 0 || step != Step::Eval => {
                                state.advance_init(step);
                                break 'response;
                            }
                            parser::Kind::Error(_) => crate::init::Kind::Rejected,
                            _ => crate::init::Kind::Unexpected,
                        };
                        // SAFETY: count was emitted by this unchanged input's grammar.
                        let view = unsafe {
                            <_ as hold::raw::Retain<'d>>::project(
                                buffer::View::new(bytes.get_unchecked(..count.get())),
                                origin,
                            )
                        };
                        let mut frame = MaybeUninit::<Shared<resident::State<'d>>>::uninit();
                        match if cartel_core::memory::RETENTION.can_share(count, &view) {
                            <_ as hold::raw::Retain<'d>>::try_retain(view, budget, &mut frame)
                        } else {
                            <_ as hold::raw::Retain<'d>>::try_copy(view, budget, &mut frame)
                        } {
                            Ok(()) => {
                                // SAFETY: successful retention initialized this Shared once.
                                let frame = unsafe { frame.assume_init() };
                                storage.tapes.release(tail);
                                init::fail(
                                    port,
                                    client::Failure::Handshake(crate::init::Failure {
                                        step,
                                        kind,
                                        frame: Ok(frame),
                                    }),
                                    id,
                                    close,
                                    driver,
                                );
                            }
                            Err(cause) => {
                                storage.tapes.release(tail);
                                if matches!(root, parser::Kind::Array(len) if len != 0) {
                                    storage.release();
                                }
                                port.fail_reply(
                                    client::Failure::ResponseRetention(cause),
                                    id,
                                    state,
                                    close,
                                    driver,
                                );
                                // SAFETY: the same complete prefix is consumed on retention failure.
                                unsafe {
                                    buffer::raw::Input::from(&mut *source)
                                        .prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                }
                                .commit();
                                conn.direct();
                                return Ok(true);
                            }
                        }
                    }
                }
                Phase::Ready => {
                    let (start, end) = match root {
                        parser::Kind::Status(span)
                        | parser::Kind::Bulk(span)
                        | parser::Kind::Error(span) => span.parts(),
                        parser::Kind::Array(_) => (0, extent as usize),
                        parser::Kind::Nil | parser::Kind::Ok | parser::Kind::Integer(_) => (0, 0),
                    };
                    let mut frame = MaybeUninit::uninit();
                    if end != 0 {
                        // SAFETY: these normalized root/child bounds came from this View's grammar.
                        let view = unsafe {
                            <_ as hold::raw::Retain<'d>>::project(
                                buffer::View::new(bytes.get_unchecked(start..end)),
                                origin,
                            )
                        };
                        if let Err(cause) =
                            if cartel_core::memory::RETENTION.can_share(view.len(), &view) {
                                <_ as hold::raw::Retain<'d>>::try_retain(view, budget, &mut frame)
                            } else {
                                <_ as hold::raw::Retain<'d>>::try_copy(view, budget, &mut frame)
                            }
                        {
                            storage.tapes.release(tail);
                            if matches!(root, parser::Kind::Array(len) if len != 0) {
                                storage.release();
                            }
                            port.fail_reply(
                                client::Failure::ResponseRetention(cause),
                                id,
                                state,
                                close,
                                driver,
                            );
                            // SAFETY: the same complete prefix is consumed on retention failure.
                            unsafe {
                                buffer::raw::Input::from(&mut *source)
                                    .prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                            }
                            .commit();
                            conn.direct();
                            return Ok(true);
                        }
                    }
                    let amount = usage::Counted::new(count.get() as u32, values);
                    // SAFETY: frame and child tail retain this root and original amount.
                    if !unsafe {
                        port.publish_reply(
                            root, &mut frame, &mut tail, extent, amount, storage, id, state, close,
                            driver,
                        )
                    } {
                        let pending = Pending {
                            root,
                            frame,
                            tail,
                            extent,
                            amount,
                            storage,
                        };
                        // SAFETY: completed backpressure consumes this exact source prefix.
                        unsafe {
                            buffer::raw::Input::from(&mut *source)
                                .prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                        }
                        .commit();
                        *conn.direct() = response::flow::Pending::Blocked(pending);
                        return Ok(false);
                    }
                }
                Phase::Offline | Phase::Advance(_) | Phase::Unsolicited => {
                    port.fail_reply(
                        client::Failure::UnexpectedResponse,
                        id,
                        state,
                        close,
                        driver,
                    );
                    storage.tapes.release(tail);
                }
            }
        } else {
            storage.tapes.release(tail);
        }
        if matches!(root, parser::Kind::Array(len) if len != 0) {
            storage.release();
        }
        // SAFETY: complete root/count originate in this unchanged input.
        unsafe { buffer::raw::Input::from(source).prefix::<{ transfer::MAX_BYTES as u32 }>(0, count) }
            .commit();
        conn.direct();
        Ok(true)
    }

    fn decode_eof<A: response::work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.admit(work) {
            return Ok(false);
        }
        let port = self.root.port();
        let (source, parser, state, _) = conn.parts();
        let failure = parser.eof(source.as_ref().len(), port.codec.frame);
        if let Some(failure) = failure {
            response_reply::reject(port, failure, id, state, close, driver);
        }
        *conn.clear(&port.codec) = response::flow::Pending::default();
        Ok(true)
    }

    fn resume<A: response::work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        work: &mut A,
        close: &impl close::Request,
        _: driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        if !work.admit() {
            return;
        }
        let port = self.root.port();
        let (_, _, state, pending) = conn.parts();
        let whole = ptr::from_mut(pending);
        let record = match pending {
            response::flow::Pending::Ready(record) | response::flow::Pending::Blocked(record) => {
                record
            }
            _ => return,
        };
        let root = record.root;
        let storage = record.storage;
        // SAFETY: only the original initialized fields and their captured amount
        // are lent. Rejection leaves all fields intact; success consumes them.
        let consumed = unsafe {
            port.publish_reply(
                root,
                &mut record.frame,
                &mut record.tail,
                record.extent,
                record.amount,
                storage,
                id,
                state,
                close,
                driver,
            )
        };
        if consumed {
            // SAFETY: publication ended the frame/child ownership. No Flow/P
            // access or fallible operation occurs before ending the same parent.
            if matches!(root, parser::Kind::Array(len) if len != 0) {
                storage.release();
            }
            unsafe { ptr::write(whole, response::flow::Pending::default()) };
        } else {
            pending.block();
        }
    }
}

#[derive(Clone, Copy)]
pub enum Bulk<const W: usize> {}

#[derive(Clone, Copy)]
pub enum Maybe {}

#[derive(Clone, Copy)]
pub enum Scored<const TEXT: bool = false> {}

trait Collection<const W: usize> {
    const NIL: bool = false;
    const SCORED: bool = false;
    const EXPECTED: reply::Expectation = reply::Expectation::Bulk;
}

impl<const W: usize> Collection<W> for Bulk<W> {}

impl Collection<1> for Maybe {
    const NIL: bool = true;
    const EXPECTED: reply::Expectation = reply::Expectation::BulkOrNil;
}

impl Collection<2> for Scored {
    const SCORED: bool = true;
}

pub struct Iter<'a, 's, 'd, K> {
    source: &'a MaybeUninit<ptr::NonNull<Array<'s, 'd>>>,
    cursor: storage::Cursor<K>,
}

impl<K> Iter<'_, '_, '_, K> {
    pub(crate) fn remaining(&self) -> u32 {
        self.cursor.remaining()
    }
}

impl<'a, const W: usize> Iterator for Iter<'a, '_, '_, Bulk<W>> {
    type Item = [&'a [u8]; W];

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.cursor.pop()?;
        // SAFETY: positive cursor carries this field from the same live Node.
        let source = unsafe { self.source.assume_init().as_ref() };
        let spans = source.nodes.bulks::<W>(next);
        Some(spans.map(|span| bytes(source.frame.as_ref(), span)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, Maybe> {
    type Item = Option<&'a [u8]>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.cursor.pop()?;
        // SAFETY: only a positive validated cursor can reach the stored address.
        let source = unsafe { self.source.assume_init().as_ref() };
        let [span] = source.nodes.optionals::<1>(next);
        Some(span.map(|span| bytes(source.frame.as_ref(), span)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}
impl<K> ExactSizeIterator for Iter<'_, '_, '_, K> where Self: Iterator {}
impl<K> iter::FusedIterator for Iter<'_, '_, '_, K> where Self: Iterator {}

/// A borrowed cursor over the validated children of one array.
pub struct Reader<'a, 's, 'd> {
    source: &'a Array<'s, 'd>,
    cursor: storage::Cursor,
}

impl<'a> Reader<'a, '_, '_> {
    pub fn next_event(&mut self) -> Option<value::Event<&'a [u8], usize>> {
        let value = self.source.nodes.event(&mut self.cursor)?;
        Some(match value {
            parser::Kind::Nil => value::Event::Nil,
            parser::Kind::Ok => value::Event::Ok,
            parser::Kind::Status(span) => {
                value::Event::Status(bytes(self.source.frame.as_ref(), span))
            }
            parser::Kind::Error(span) => {
                value::Event::Error(bytes(self.source.frame.as_ref(), span))
            }
            parser::Kind::Integer(value) => value::Event::Integer(value),
            parser::Kind::Bulk(span) => {
                value::Event::Bulk(bytes(self.source.frame.as_ref(), span))
            }
            parser::Kind::Array(len) => value::Event::Array(len as usize),
        })
    }

    pub fn finish(self) -> Result<(), crate::protocol::Error> {
        match std::num::NonZero::<u32>::new(self.cursor.remaining()) {
            None => Ok(()),
            Some(left) => Err(crate::protocol::Error::Values { remaining: left }),
        }
    }
}

impl<'s, 'd> Array<'s, 'd> {
    pub fn reader(&self) -> Reader<'_, 's, 'd> {
        Reader {
            source: self,
            cursor: self.nodes.cursor(),
        }
    }
}

pub(crate) struct Selected<'d, const N: usize> {
    frame: Shared<resident::State<'d>>,
    spans: [parser::Span; N],
}

impl<const N: usize> Selected<'_, N> {
    pub(crate) fn values(&self) -> [&[u8]; N] {
        values(&self.frame, self.spans)
    }
}

fn values<'a, const W: usize>(
    frame: &'a Shared<resident::State<'_>>,
    spans: [parser::Span; W],
) -> [&'a [u8]; W] {
    spans.map(|span| bytes(frame.as_ref(), span))
}

/// A retained child array carrying its validated row form.
pub struct Groups<'s, 'arena, 'region, const W: usize, K = Bulk<W>> {
    owner: retain::Node<
        'arena,
        'region,
        Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
    array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
    cursor: storage::Cursor<K>,
}

impl<'s, 'arena, 'region, const W: usize, K> Groups<'s, 'arena, 'region, W, K> {
    pub fn len(&self) -> usize {
        self.cursor.remaining() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> Iter<'_, 's, 'region, K>
    where
        K: Copy,
    {
        Iter {
            source: &self.array,
            cursor: self.cursor,
        }
    }
}

impl<'a, 's, 'arena, 'region, const W: usize, K> IntoIterator
    for &'a Groups<'s, 'arena, 'region, W, K>
where
    K: Copy,
    Iter<'a, 's, 'region, K>: Iterator,
{
    type Item = <Iter<'a, 's, 'region, K> as Iterator>::Item;
    type IntoIter = Iter<'a, 's, 'region, K>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_chunks<const N: usize>(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, N>, Rejected<Self, storage::Length>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.cursor.remaining() as usize;
        if !actual.is_multiple_of(N) {
            return Err(Rejected::new(self, storage::Length { width: N, actual }));
        }
        Ok(Groups {
            owner: self.owner,
            array: self.array,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: (actual / N) as u32,
                state: marker::PhantomData,
            },
        })
    }
}

/// One retained bulk batch carrying its exact cardinality.
pub struct Exact<'s, 'arena, 'region, const N: usize> {
    owner: retain::Node<
        'arena,
        'region,
        Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
    array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
    first: parser::Key<parser::Occupied>,
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn as_array(&self) -> [&[u8]; N] {
        // SAFETY: exact positive cardinality admits this original Array field.
        let stored = unsafe { self.array.assume_init().as_ref() };
        let mut next = self.first;
        values(&stored.frame, stored.nodes.bulks::<N>(&mut next))
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 2, Scored> {
    pub fn try_text(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, 2, Scored<true>>, Rejected<Self, (usize, str::Utf8Error)>>
    {
        for (index, (member, _)) in self.iter().enumerate() {
            if let Err(error) = str::from_utf8(member) {
                return Err(Rejected::new(self, (index, error)));
            }
        }
        Ok(Groups {
            owner: self.owner,
            array: self.array,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: self.cursor.remaining,
                state: marker::PhantomData,
            },
        })
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, Scored> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.cursor.pop()?;
        // SAFETY: a positive validated cursor belongs to this same stable Array.
        let source = unsafe { self.source.assume_init().as_ref() };
        let (span, score) = source.nodes.scored(next);
        Some((bytes(source.frame.as_ref(), span), score))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, Scored<true>> {
    type Item = (&'a str, f64);

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.cursor.pop()?;
        // SAFETY: a positive validated cursor belongs to this same stable Array.
        let source = unsafe { self.source.assume_init().as_ref() };
        let (span, score) = source.nodes.scored(next);
        // SAFETY: construction validated every member of this unchanged frame.
        Some((
            unsafe { str::from_utf8_unchecked(bytes(source.frame.as_ref(), span)) },
            score,
        ))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

/// The current row and destruction authority for its unchanged reply.
pub struct Row<'p, 's, 'arena, 'region, const W: usize> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
    cursor: storage::Cursor<Bulk<W>>,
    spans: [parser::Span; W],
}

impl<'s, 'arena, 'region, const W: usize> Groups<'s, 'arena, 'region, W> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        Groups {
            owner: self.owner,
            array: self.array,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: self.cursor.remaining() * W as u32,
                state: marker::PhantomData,
            },
        }
    }

    pub fn first<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ControlFlow<slot::Occupied<'p, Self>, Row<'p, 's, 'arena, 'region, W>> {
        let cursor = self.cursor;
        Row::next(slot::raw::Vacant::new(place).insert(self), cursor)
    }
}

impl<'p, 's, 'arena, 'region, const W: usize> Row<'p, 's, 'arena, 'region, W> {
    fn next(
        owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
        mut cursor: storage::Cursor<Bulk<W>>,
    ) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        match cursor.pop() {
            Some(next) => {
                // SAFETY: this positive cursor was validated for the owned Node's Array.
                let stored = unsafe { owner.array.assume_init().as_ref() };
                let spans = stored.nodes.bulks::<W>(next);
                ControlFlow::Continue(Self {
                    owner,
                    cursor,
                    spans,
                })
            }
            None => ControlFlow::Break(owner),
        }
    }

    pub fn values(&self) -> [&[u8]; W] {
        values(
            &unsafe { self.owner.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn index(&self) -> usize {
        self.owner.len() - self.cursor.remaining() as usize - 1
    }

    pub fn advance(self) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        Self::next(self.owner, self.cursor)
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let owner = self.owner.into_inner();
        // SAFETY: this row carries the sole live Array field and ends all loans.
        let stored = unsafe { owner.array.assume_init().as_ptr().read() };
        let keep = unsafe { owner.owner.recycle() };
        failure(stored, keep, self.spans, error)
    }
}

/// One exact owner and its current selected fields.
pub struct ExactRow<'s, 'arena, 'region, const N: usize, const W: usize = N, const NEXT: usize = 0>
{
    owner: Exact<'s, 'arena, 'region, N>,
    spans: [parser::Span; W],
    after: [parser::Key<parser::Occupied>; NEXT],
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        Groups {
            owner: self.owner,
            array: self.array,
            cursor: storage::Cursor {
                next: mem::MaybeUninit::new(self.first),
                remaining: N as u32,
                state: marker::PhantomData,
            },
        }
    }

    pub fn row(self) -> ExactRow<'s, 'arena, 'region, N> {
        self.select::<N, 0>()
    }

    pub fn first(self) -> ExactRow<'s, 'arena, 'region, N, 1, 1> {
        self.select::<1, 1>()
    }

    fn select<const W: usize, const NEXT: usize>(
        self,
    ) -> ExactRow<'s, 'arena, 'region, N, W, NEXT> {
        const {
            assert!(N > 0 && ((W == N && NEXT == 0) || (W == 1 && NEXT == 1)));
        };
        let mut next = self.first;
        // SAFETY: the exact width admits these fields of this same live Array.
        let spans = unsafe { self.array.assume_init().as_ref() }
            .nodes
            .bulks::<W>(&mut next);
        ExactRow {
            owner: self,
            spans,
            after: [next; NEXT],
        }
    }
}

impl<'s, 'arena, 'region, const N: usize, const W: usize, const NEXT: usize>
    ExactRow<'s, 'arena, 'region, N, W, NEXT>
{
    pub fn values(&self) -> [&[u8]; W] {
        values(
            &unsafe { self.owner.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn into_inner(self) -> Exact<'s, 'arena, 'region, N> {
        self.owner
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let owner = self.owner;
        // SAFETY: this row owns the selected Array and ends all field loans.
        let stored = unsafe { owner.array.assume_init().as_ptr().read() };
        let keep = unsafe { owner.owner.recycle() };
        failure(stored, keep, self.spans, error)
    }
}

mod arity {
    pub trait Count {
        const LEN: usize;
    }

    impl Count for () {
        const LEN: usize = 0;
    }

    impl<R: Count> Count for (R,) {
        const LEN: usize = R::LEN + 1;
    }
}

pub struct Tail<'a, 's, 'd, R> {
    source: &'a Array<'s, 'd>,
    selected: &'a mut parser::Span,
    next: parser::Key<parser::Occupied>,
    remaining: marker::PhantomData<fn() -> R>,
}

impl<'s, 'arena, 'region, const N: usize> ExactRow<'s, 'arena, 'region, N, 1, 1> {
    pub fn take<E>(self, error: E) -> Rejected<value::Bytes<'arena, 'region>, E> {
        let [span] = self.spans;
        let owner = self.owner;
        // SAFETY: this row owns the selected Array and ends all field loans.
        let stored = unsafe { owner.array.assume_init().as_ptr().read() };
        let keep = unsafe { owner.owner.recycle() };
        Rejected::new(take(stored, keep, span), error)
    }

    /// Borrows the original tail after the first field.
    pub fn tail<R: arity::Count>(&mut self) -> Tail<'_, 's, 'region, R> {
        const { assert!(N > 0 && R::LEN == N - 1) };
        let [next] = self.after;
        let [selected] = &mut self.spans;
        // SAFETY: the owner keeps this original Array alive throughout both loans.
        let source = unsafe { self.owner.array.assume_init().as_ref() };
        Tail {
            source,
            selected,
            next,
            remaining: marker::PhantomData,
        }
    }
}

impl<'a, 's, 'd, R> Tail<'a, 's, 'd, (R,)> {
    fn read(&mut self) -> &'a [u8] {
        let [span] = self.source.nodes.bulks::<1>(&mut self.next);
        *self.selected = span;
        bytes(self.source.frame.as_ref(), span)
    }

    pub fn next(mut self) -> (&'a [u8], Tail<'a, 's, 'd, R>) {
        let value = self.read();
        (
            value,
            Tail {
                source: self.source,
                selected: self.selected,
                next: self.next,
                remaining: marker::PhantomData,
            },
        )
    }
}

impl<'a> Tail<'a, '_, '_, ((),)> {
    pub fn last(mut self) -> &'a [u8] {
        self.read()
    }
}

fn take<'arena, 'region>(
    stored: Array<'_, 'region>,
    keep: retain::Held<'arena, 'region>,
    span: parser::Span,
) -> value::Bytes<'arena, 'region> {
    let Array { frame, nodes, .. } = stored;
    let frame = project(frame, span);
    let value = value::Bytes::new(frame, keep.into_parts().0);
    drop(nodes);
    value
}

fn failure<'arena, 'region, E, D, const W: usize>(
    stored: Array<'_, 'region>,
    keep: retain::Held<'arena, 'region>,
    mut spans: [parser::Span; W],
    error: bulks::Select<E, D, W>,
) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
    match error.0 {
        bulks::Selection::Value { index, error } => pair::VisitError::Value {
            value: take(stored, keep, *index.get_mut(&mut spans)),
            error,
        },
        bulks::Selection::Domain(error) => {
            drop(keep);
            drop(stored);
            pair::VisitError::Domain(error)
        }
    }
}

/// A prior pair retained only after an actual application failure.
pub struct SelectedPending<'p, 's, 'arena, 'region, E> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, 2>>,
    cursor: storage::Cursor<Bulk<2>>,
    spans: [parser::Span; 2],
    index: usize,
    error: E,
}

impl<'p, 's, 'arena, 'region> Row<'p, 's, 'arena, 'region, 2> {
    pub fn reject<E>(self, error: E) -> pair::Rejected<'arena, 'region, E> {
        let index = self.index();
        reject(self.owner, self.spans, index, error)
    }

    pub fn remember<E>(self, error: E) -> SelectedPending<'p, 's, 'arena, 'region, E> {
        let index = self.index();
        SelectedPending {
            owner: self.owner,
            cursor: self.cursor,
            spans: self.spans,
            index,
            error,
        }
    }
}

pub struct PendingRow<'a, 'p, 's, 'arena, 'region, E> {
    pending: &'a mut SelectedPending<'p, 's, 'arena, 'region, E>,
    spans: [parser::Span; 2],
}

impl<'p, 's, 'arena, 'region, E> SelectedPending<'p, 's, 'arena, 'region, E> {
    pub fn following(&mut self) -> Option<PendingRow<'_, 'p, 's, 'arena, 'region, E>> {
        let next = self.cursor.pop()?;
        // SAFETY: this following row still borrows the same original Node.
        let spans = unsafe { self.owner.array.assume_init().as_ref() }
            .nodes
            .bulks::<2>(next);
        Some(PendingRow {
            pending: self,
            spans,
        })
    }

    pub fn reject(self) -> pair::Rejected<'arena, 'region, E> {
        reject(self.owner, self.spans, self.index, self.error)
    }
}

impl<E> PendingRow<'_, '_, '_, '_, '_, E> {
    pub fn values(&self) -> [&[u8]; 2] {
        values(
            &unsafe { self.pending.owner.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn select(self, error: E) {
        self.pending.spans = self.spans;
        self.pending.index =
            self.pending.owner.len() - self.pending.cursor.remaining() as usize - 1;
        self.pending.error = error;
    }
}

fn reject<'arena, 'region, E>(
    owner: slot::Occupied<'_, Groups<'_, 'arena, 'region, 2>>,
    spans: [parser::Span; 2],
    index: usize,
    error: E,
) -> pair::Rejected<'arena, 'region, E> {
    let owner = owner.into_inner();
    // SAFETY: both selected spans belong to this sole initialized Array field.
    let Array { frame, nodes, .. } = unsafe { owner.array.assume_init().as_ptr().read() };
    let keep = unsafe { owner.owner.recycle() };
    let rejected = pair::Rejected {
        frame: (Selected { frame, spans }, keep.into_parts().0),
        index,
        error,
    };
    drop(nodes);
    rejected
}

fn actual<'s, 'arena, 'region, const ID: u8>(
    owner: retain::Node<
        'arena,
        'region,
        Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
    expected: reply::Expectation,
) -> client::ReplyError<'arena, 'region, ID> {
    let actual = match owner.get() {
        value::Event::Nil => reply::Actual::Nil,
        value::Event::Ok => reply::Actual::Ok,
        value::Event::Integer(value) => reply::Actual::Integer(*value),
        value::Event::Status(frame) => {
            // SAFETY: this selected Shared is the entire owning payload.
            let frame = unsafe { ptr::read(frame) };
            let keep = unsafe { owner.recycle() };
            let actual = reply::Actual::Status(value::Bytes::new(frame, keep.into_parts().0));
            return reply::Decode::Expected { expected, actual }.into();
        }
        value::Event::Bulk(frame) => {
            // SAFETY: this selected Shared is the entire owning payload.
            let frame = unsafe { ptr::read(frame) };
            let keep = unsafe { owner.recycle() };
            let actual = reply::Actual::Bulk(value::Bytes::new(frame, keep.into_parts().0));
            return reply::Decode::Expected { expected, actual }.into();
        }
        value::Event::Error(frame) => {
            // SAFETY: this selected Shared is the entire owning payload.
            let frame = unsafe { ptr::read(frame) };
            let keep = unsafe { owner.recycle() };
            return reply::Failure::Server(value::Bytes::new(frame, keep.into_parts().0));
        }
        value::Event::Array(array) => {
            // SAFETY: this original Array contains every owning field of the root.
            let Array { frame, nodes, len } = unsafe { ptr::read(array) };
            let keep = unsafe { owner.recycle() };
            let (credit, _) = keep.into_parts();
            drop(frame);
            drop(nodes);
            let actual = reply::Actual::Array { len: len as usize };
            let failure = reply::Decode::Expected { expected, actual }.into();
            drop(credit);
            return failure;
        }
    };
    // SAFETY: only Nil, Ok, or Integer reach this point; no owning payload remains.
    let keep = unsafe { owner.recycle() };
    let (credit, _) = keep.into_parts();
    let failure = reply::Decode::Expected { expected, actual }.into();
    drop(credit);
    failure
}

enum Fault {
    NegativeCursor(i64),
    ArrayLength {
        expected: usize,
        actual: usize,
    },
    Expected {
        expected: reply::Expectation,
        actual: parser::Kind,
    },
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
    const fn expected(expected: reply::Expectation, actual: parser::Kind) -> Self {
        Self::Expected { expected, actual }
    }

    fn into_reply<'arena, 'region, const ID: u8>(
        self,
        frame: Shared<resident::State<'region>>,
        keep: retain::Held<'arena, 'region>,
    ) -> client::ReplyError<'arena, 'region, ID> {
        let (credit, _) = keep.into_parts();
        match self {
            Self::NegativeCursor(value) => reply::Decode::NegativeCursor(value).into(),
            Self::ArrayLength { expected, actual } => {
                reply::Decode::ArrayLength { expected, actual }.into()
            }
            Self::Expected { expected, actual } => {
                let actual = match actual {
                    parser::Kind::Nil => reply::Actual::Nil,
                    parser::Kind::Ok => reply::Actual::Ok,
                    parser::Kind::Integer(value) => reply::Actual::Integer(value),
                    parser::Kind::Status(span) => {
                        reply::Actual::Status(value::Bytes::new(project(frame, span), credit))
                    }
                    parser::Kind::Bulk(span) => {
                        reply::Actual::Bulk(value::Bytes::new(project(frame, span), credit))
                    }
                    parser::Kind::Array(len) => reply::Actual::Array { len: len as usize },
                    parser::Kind::Error(span) => {
                        return reply::Failure::Server(value::Bytes::new(
                            project(frame, span),
                            credit,
                        ));
                    }
                };
                reply::Decode::Expected { expected, actual }.into()
            }
            Self::Float { span, reason } => reply::Failure::Number(reply::Number::Float {
                value: value::Bytes::new(project(frame, span), credit),
                cause: reason,
            }),
            Self::Integer { span, reason } => reply::Failure::Number(reply::Number::Integer {
                value: value::Bytes::new(project(frame, span), credit),
                cause: reason,
            }),
        }
    }
}

impl<'s, 'region> Array<'s, 'region> {
    fn slice(&self, span: parser::Span) -> &[u8] {
        bytes(self.frame.as_ref(), span)
    }

    fn number(&self, value: parser::Kind) -> Result<f64, Fault> {
        match value {
            parser::Kind::Bulk(span) | parser::Kind::Status(span) => {
                scalar::parse_float(self.slice(span))
                    .map_err(|reason| Fault::Float { span, reason })
            }
            parser::Kind::Integer(value) => Ok(value as f64),
            actual => Err(Fault::expected(reply::Expectation::Float, actual)),
        }
    }

    fn number_next(
        &self,
        key: parser::Key<parser::Occupied>,
    ) -> Result<parser::Key<parser::Occupied>, Fault> {
        let node = self.nodes.read(key);
        let value = self.number(node.kind())?;
        self.nodes.write(key, node.with_float(value));
        Ok(node.next())
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> value::Reply<'s, 'arena, 'region, ID> {
    fn failure(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        error: Fault,
    ) -> client::ReplyError<'arena, 'region, ID> {
        // SAFETY: each caller selected this same Array before reporting its child.
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
        let failure = error.into_reply(frame, keep);
        drop(nodes);
        failure
    }

    fn reject(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        error: Fault,
    ) -> client::ReplyError<'arena, 'region, ID> {
        // SAFETY: a positive child cursor produced this fault from the same Array.
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
        drop(nodes);
        error.into_reply(frame, keep)
    }

    fn groups<const W: usize, K: Collection<W>>(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        start: storage::Array,
    ) -> Result<Groups<'s, 'arena, 'region, W, K>, client::ReplyError<'arena, 'region, ID>> {
        const { assert!(W != 0 && W <= u32::MAX as usize) };
        let actual = start.len as usize;
        if !actual.is_multiple_of(W) {
            // SAFETY: a nonmultiple width has positive length and a live Array.
            let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
            let keep = unsafe { self.0.recycle() };
            drop(nodes);
            drop(frame);
            drop(keep);
            return Err(reply::Decode::ArrayMultiple { width: W, actual }.into());
        }
        let remaining = (actual / W) as u32;
        let mut cursor: storage::Cursor = storage::Cursor {
            next: start.next,
            remaining: if K::SCORED { remaining } else { start.len },
            state: marker::PhantomData,
        };
        while let Some(next) = cursor.pop() {
            // SAFETY: this positive cursor and address belong to the same live Array.
            let stored = unsafe { array.assume_init().as_ref() };
            let node = stored.nodes.read(*next);
            let value = node.kind();
            match value {
                parser::Kind::Bulk(_) => {}
                parser::Kind::Nil if K::NIL => {}
                _ => return Err(self.reject(array, Fault::expected(K::EXPECTED, value))),
            }
            *next = if K::SCORED {
                match stored.number_next(node.next()) {
                    Ok(next) => next,
                    Err(error) => return Err(self.reject(array, error)),
                }
            } else {
                node.next()
            };
        }
        Ok(Groups {
            owner: self.0,
            array,
            cursor: storage::Cursor {
                next: start.next,
                remaining,
                state: marker::PhantomData,
            },
        })
    }

    fn coordinates(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        start: storage::Array,
    ) -> Result<coords::Coordinates<'s, 'arena, 'region>, client::ReplyError<'arena, 'region, ID>>
    {
        let mut cursor: storage::Cursor = storage::Cursor {
            next: start.next,
            remaining: start.len,
            state: marker::PhantomData,
        };
        while let Some(next) = cursor.pop() {
            // SAFETY: the original positive array cursor keeps this field live.
            let stored = unsafe { array.assume_init().as_ref() };
            let node = stored.nodes.read(*next);
            *next = node.next();
            match node.kind() {
                parser::Kind::Nil => continue,
                parser::Kind::Array(2) => {}
                parser::Kind::Array(len) => {
                    return Err(self.reject(
                        array,
                        Fault::ArrayLength {
                            expected: 2,
                            actual: len as usize,
                        },
                    ));
                }
                actual => {
                    return Err(self.reject(
                        array,
                        Fault::expected(reply::Expectation::ArrayOrNil, actual),
                    ));
                }
            }
            for _ in 0..2 {
                *next = match stored.number_next(*next) {
                    Ok(next) => next,
                    Err(fault) => return Err(self.reject(array, fault)),
                };
            }
        }
        let proof = storage::Cursor {
            next: start.next,
            remaining: start.len,
            state: marker::PhantomData,
        };
        // SAFETY: Nil returns at the caller; this address is the original Array.
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
        drop(frame);
        Ok(coords::Coordinates {
            coordinates: nodes.region(proof),
            _values: keep.into_parts().1,
        })
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> value::Reply<'s, 'arena, 'region, ID> {
    fn discard(self) -> Result<(), value::Bytes<'arena, 'region>> {
        match self.0.get() {
            value::Event::Error(frame) => {
                // SAFETY: the selected Shared is this variant's entire owning payload.
                let frame = unsafe { ptr::read(frame) };
                let keep = unsafe { self.0.recycle() };
                Err(value::Bytes::new(frame, keep.into_parts().0))
            }
            value::Event::Array(array) => {
                let mut cursor = array.nodes.cursor();
                while let Some(value) = array.nodes.event(&mut cursor) {
                    if let parser::Kind::Error(span) = value {
                        // SAFETY: the current error span belongs to this sole Array.
                        let array = unsafe { ptr::read(array) };
                        let keep = unsafe { self.0.recycle() };
                        return Err(take(array, keep, span));
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn bytes<const TYPE_NAME: bool>(
        self,
    ) -> Result<value::Bytes<'arena, 'region>, client::ReplyError<'arena, 'region, ID>> {
        let frame = match self.0.get() {
            value::Event::Bulk(frame) => frame,
            value::Event::Status(frame) if TYPE_NAME => frame,
            _ => {
                return Err(actual(
                    self.0,
                    if TYPE_NAME {
                        reply::Expectation::TypeName
                    } else {
                        reply::Expectation::Bulk
                    },
                ));
            }
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let frame = unsafe { ptr::read(frame) };
        let keep = unsafe { self.0.recycle() };
        Ok(value::Bytes::new(frame, keep.into_parts().0))
    }

    fn optional_bytes(
        self,
    ) -> Result<Option<value::Bytes<'arena, 'region>>, client::ReplyError<'arena, 'region, ID>>
    {
        let frame = match self.0.get() {
            value::Event::Nil => return Ok(None),
            value::Event::Bulk(frame) => frame,
            _ => return Err(actual(self.0, reply::Expectation::BulkOrNil)),
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let frame = unsafe { ptr::read(frame) };
        let keep = unsafe { self.0.recycle() };
        Ok(Some(value::Bytes::new(frame, keep.into_parts().0)))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for ()
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        wire.discard().map_err(reply::Failure::Server)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for i64
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value,
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::signed(frame.as_ref()) {
                    Ok(value) => value,
                    Err(reason) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let frame = unsafe { ptr::read(frame) };
                        let keep = unsafe { wire.0.recycle() };
                        return Err(reply::Failure::Number(reply::Number::Integer {
                            value: value::Bytes::new(frame, keep.into_parts().0),
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Integer));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for u64
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => {
                if *value < 0 {
                    return Err(reply::Decode::NegativeInteger(*value).into());
                } else {
                    *value as u64
                }
            }
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::unsigned(frame.as_ref()) {
                    Ok(value) => value,
                    Err(scalar::Error::Negative(value)) => {
                        return Err(reply::Decode::NegativeInteger(value).into());
                    }
                    Err(scalar::Error::Invalid(reason)) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let frame = unsafe { ptr::read(frame) };
                        let keep = unsafe { wire.0.recycle() };
                        return Err(reply::Failure::Number(reply::Number::Integer {
                            value: value::Bytes::new(frame, keep.into_parts().0),
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Integer));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for f64
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value as f64,
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::parse_float(frame.as_ref()) {
                    Ok(value) => value,
                    Err(reason) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let frame = unsafe { ptr::read(frame) };
                        let keep = unsafe { wire.0.recycle() };
                        return Err(reply::Failure::Number(reply::Number::Float {
                            value: value::Bytes::new(frame, keep.into_parts().0),
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Float));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for Option<u64>
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Nil => return Ok(None),
            value::Event::Integer(value) => {
                if *value < 0 {
                    return Err(reply::Decode::NegativeInteger(*value).into());
                } else {
                    *value as u64
                }
            }
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::unsigned(frame.as_ref()) {
                    Ok(value) => value,
                    Err(scalar::Error::Negative(value)) => {
                        return Err(reply::Decode::NegativeInteger(value).into());
                    }
                    Err(scalar::Error::Invalid(reason)) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let frame = unsafe { ptr::read(frame) };
                        let keep = unsafe { wire.0.recycle() };
                        return Err(reply::Failure::Number(reply::Number::Integer {
                            value: value::Bytes::new(frame, keep.into_parts().0),
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::IntegerOrNil));
            }
        };
        drop(wire);
        Ok(Some(value))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for Option<f64>
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Nil => return Ok(None),
            value::Event::Integer(value) => *value as f64,
            value::Event::Bulk(frame) | value::Event::Status(frame) => {
                match scalar::parse_float(frame.as_ref()) {
                    Ok(value) => value,
                    Err(reason) => {
                        // SAFETY: the selected Shared is the entire owning payload.
                        let frame = unsafe { ptr::read(frame) };
                        let keep = unsafe { wire.0.recycle() };
                        return Err(reply::Failure::Number(reply::Number::Float {
                            value: value::Bytes::new(frame, keep.into_parts().0),
                            cause: reason,
                        }));
                    }
                }
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::FloatOrNil));
            }
        };
        drop(wire);
        Ok(Some(value))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for bool
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let value = match wire.0.get() {
            value::Event::Integer(value) => *value != 0,
            value::Event::Ok => true,
            value::Event::Nil => false,
            _ => {
                return Err(actual(wire.0, reply::Expectation::Boolean));
            }
        };
        drop(wire);
        Ok(value)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for Option<value::Bytes<'arena, 'region>>
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        wire.optional_bytes()
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for value::Bytes<'arena, 'region>
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        wire.bytes::<false>()
    }
}

impl<'s, 'arena, 'region: 'arena, const W: usize, const ID: u8, K: Collection<W>>
    TryFrom<value::Reply<'s, 'arena, 'region, ID>> for Groups<'s, 'arena, 'region, W, K>
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (array, start) = match wire.0.get() {
            value::Event::Array(array) => (
                MaybeUninit::new(ptr::NonNull::from(array)),
                storage::Array {
                    next: array.nodes.cursor().next,
                    len: array.len,
                },
            ),
            value::Event::Nil => (
                MaybeUninit::uninit(),
                storage::Array {
                    next: MaybeUninit::uninit(),
                    len: 0,
                },
            ),
            _ => {
                return Err(actual(wire.0, reply::Expectation::Array));
            }
        };
        wire.groups::<W, K>(array, start)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
{
    type Error = client::ReplyError<'arena, 'region, ID>;
    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (array, start) = match wire.0.get() {
            value::Event::Array(array) => (
                MaybeUninit::new(ptr::NonNull::from(array)),
                storage::Array {
                    next: array.nodes.cursor().next,
                    len: array.len,
                },
            ),
            value::Event::Nil => {
                // SAFETY: this selected variant has no owning payload.
                let keep = unsafe { wire.0.recycle() };
                return Ok(coords::Coordinates {
                    coordinates: storage::Tape::empty().region(storage::Cursor::empty()),
                    _values: keep.into_parts().1,
                });
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Array));
            }
        };
        wire.coordinates(array, start)
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'s, 'arena, 'region, N>, o3::mem::Rejected<Self, storage::Length>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.len();
        if actual != N {
            return Err(o3::mem::Rejected::new(
                self,
                storage::Length { width: N, actual },
            ));
        }
        // SAFETY: N is positive and equals the validated remaining bulk count.
        let first = unsafe { self.cursor.next.assume_init() };
        Ok(Exact {
            first,
            owner: self.owner,
            array: self.array,
        })
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1, Maybe> {
    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], value::reply::Decode<value::Bytes<'arena, 'region>>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.len();
        if actual != N {
            return Err(value::reply::Decode::ArrayLength {
                expected: N,
                actual,
            });
        }
        // SAFETY: the positive exact length keeps the original first key initialized.
        let mut next = unsafe { self.cursor.next.assume_init() };
        let stored = unsafe { self.array.assume_init().as_ref() };
        let spans = stored.nodes.optionals::<N>(&mut next);
        Ok(spans.map(|span| span.map(|span| bytes(stored.frame.as_ref(), span))))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for (value::Bytes<'arena, 'region>, value::Bytes<'arena, 'region>)
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.0.get() {
            value::Event::Array(array) => array,
            value::Event::Nil => {
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: 0,
                }
                .into());
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Array));
            }
        };
        if array.len != 2 {
            return Err(reply::Decode::ArrayLength {
                expected: 2,
                actual: array.len as usize,
            }
            .into());
        }
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the original complete array has two children.
        let first_key = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first_key);
        let first = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Bulk, value))
                );
            }
        };
        let second = match array.nodes.read(member.next()).kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Bulk, value))
                );
            }
        };
        // SAFETY: validation selected this Array and all field loans have ended.
        let Array { frame, nodes, .. } = unsafe { selected.assume_init().as_ptr().read() };
        let keep = unsafe { wire.0.recycle() };
        let cloned_frame = match frame.try_clone() {
            Ok(frame) => frame,
            Err(error) => {
                drop(frame);
                drop(nodes);
                drop(keep);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let (credit, _) = keep.into_parts();
        let cloned_credit = match credit.as_ref().map(retain::Bytes::try_clone).transpose() {
            Ok(credit) => credit,
            Err(error) => {
                drop(credit);
                drop(cloned_frame);
                drop(frame);
                drop(nodes);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let pair = (
            value::Bytes::new(project(frame, first), credit),
            value::Bytes::new(project(cloned_frame, second), cloned_credit),
        );
        drop(nodes);
        Ok(pair)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.0.get() {
            value::Event::Array(array) => array,
            value::Event::Nil => {
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: 0,
                }
                .into());
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Array));
            }
        };
        if array.len != 2 {
            return Err(reply::Decode::ArrayLength {
                expected: 2,
                actual: array.len as usize,
            }
            .into());
        }
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the same parsed array's declared positive length includes this key.
        let first_key = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first_key);
        let first = match array.number(member.kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(wire.failure(selected, error));
            }
        };
        let second = match array.number(array.nodes.read(member.next()).kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(wire.failure(selected, error));
            }
        };
        drop(wire);
        Ok(client::GeoCoord::new(first, second))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<value::Reply<'s, 'arena, 'region, ID>>
    for value::list::Scan<'s, 'arena, 'region>
{
    type Error = client::ReplyError<'arena, 'region, ID>;

    fn try_from(wire: value::Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.0.get() {
            value::Event::Array(array) => array,
            value::Event::Nil => {
                // SAFETY: the selected Nil variant has no owning payload.
                let keep = unsafe { wire.0.recycle() };
                drop(keep);
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: 0,
                }
                .into());
            }
            _ => {
                return Err(actual(wire.0, reply::Expectation::Array));
            }
        };
        if array.len != 2 {
            let actual = array.len as usize;
            // SAFETY: this original Array is the whole owning payload.
            let array = unsafe { ptr::read(array) };
            let keep = unsafe { wire.0.recycle() };
            drop(keep);
            drop(array);
            return Err(reply::Decode::ArrayLength {
                expected: 2,
                actual,
            }
            .into());
        }
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the complete root has two children in this original node.
        let first_key = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first_key);
        let span = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(wire.failure(
                    selected,
                    Fault::expected(reply::Expectation::ScanCursor, value),
                ));
            }
        };
        let cursor = match scalar::unsigned(bytes(array.frame.as_ref(), span)) {
            Ok(cursor) => cursor,
            Err(scalar::Error::Negative(value)) => {
                return Err(wire.failure(selected, Fault::NegativeCursor(value)));
            }
            Err(scalar::Error::Invalid(reason)) => {
                return Err(wire.failure(selected, Fault::Integer { span, reason }));
            }
        };
        let keys = array.nodes.read(member.next());
        let keys = match keys.kind() {
            parser::Kind::Array(len) => storage::Array {
                next: MaybeUninit::new(keys.next()),
                len,
            },
            parser::Kind::Nil => storage::Array {
                next: MaybeUninit::uninit(),
                len: 0,
            },
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Array, value))
                );
            }
        };
        let keys = wire.groups::<1, Bulk<1>>(selected, keys)?;
        Ok(Self { cursor, keys })
    }
}
