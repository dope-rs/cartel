use crate::{
    Port, client, init,
    port::app::reply::{can_read, reject},
    protocol::{
        self, Failure, Phase,
        parser::{
            Kind, Parser, Span,
            frame::{self, Step, start},
            limit,
            state::Mode,
            storage,
            storage::sealed::Tag,
        },
    },
    value::{numeric, numeric::Numeric, reply::Invalid},
};
use cartel_core::{memory, reply::usage};
use dope::{
    core::{
        driver::{self, route},
        io::transfer,
    },
    manifold::client::{
        close::{self, Request as _},
        conn,
        session::response,
    },
};
use o3::buffer::{self, hold, resident, storage::Shared};
use o3::mem::slot;
use std::{mem::MaybeUninit, num::NonZero, ops::Range};

/// The completed range belongs to the grammar's unchanged source bytes.
unsafe fn retain<'out, 'd, S: hold::raw::Retain<'d>>(
    source: &S,
    bytes: &[u8],
    range: Range<usize>,
    budget: &resident::Budget<'d>,
    out: &'out mut MaybeUninit<Shared<resident::State<'d>>>,
) -> Result<slot::Occupied<'out, Shared<resident::State<'d>>>, hold::Error> {
    // SAFETY: the parser validated this exact range before completing the response.
    let view = unsafe { S::project(buffer::View::new(bytes.get_unchecked(range)), source) };
    S::try_hold(view, budget, memory::RETENTION, slot::raw::Vacant::new(out))
}

type Input<'a, 's, 'd, S> = (
    &'a mut S,
    &'a mut Parser<'s, 'd>,
    &'a mut protocol::ConnState,
    &'a mut response::raw::Pending<frame::raw::Pending<'s, 'd>>,
);

/// The matching admitted body bounds this line and its end within u32.
/// Every relative offset comes from these bytes and is at most their length.
fn number(line: protocol::Line, body: limit::Body, cause: Invalid) -> Failure {
    let at = |offset: usize| body.start().wrapping_add(offset as u32);
    let cause = match cause {
        Invalid::Empty => protocol::Number::Empty { offset: at(0) },
        Invalid::Missing { offset } => protocol::Number::Missing { offset: at(offset) },
        Invalid::Byte { offset, actual } => protocol::Number::Byte {
            offset: at(offset),
            actual,
        },
        Invalid::Overflow { offset } => protocol::Number::Overflow { offset: at(offset) },
    };
    Failure::Invalid(protocol::Error::Number { line, cause })
}

pub(super) fn read<'s, 'd, const ID: u8>(
    (source, parser, state, pending): Input<
        '_,
        's,
        'd,
        impl hold::raw::Retain<'d> + buffer::raw::Consume,
    >,
    port: &Port<'s, 'd, ID>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    budget: &resident::Budget<'d>,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
    expected: i64,
) -> Result<Option<bool>, storage::Error> {
    let bytes: &[u8] = source.as_ref();
    if parser.state.mode.cursor() > bytes.len() || parser.state.scan > bytes.len() {
        parser.reset();
    }
    let (grammar, builder) = (&mut parser.state, &mut parser.builder);
    let byte_max = port.codec.frame;
    let node_max = port.codec.values;
    let capacity = |cause| (Failure::FrameCapacity(cause), byte_max.consumed());
    let (count, again) = 'consume: {
        let (count, root, values) = 'complete: {
            let (failure, count) = loop {
                let (end, slot, value) = match grammar.mode {
                    mode @ (Mode::Start | Mode::Marker(_)) => {
                        let cursor = mode.cursor();
                        let Some(&marker) = bytes.get(cursor) else {
                            return Ok(None);
                        };
                        let end = match byte_max.next(cursor) {
                            Ok(end) => end,
                            Err(cause) => break capacity(cause),
                        };
                        let slot = match node_max.next(builder.len) {
                            Ok(slot) => slot,
                            Err(cause) => break (Failure::ValueCapacity(cause), end.consumed()),
                        };
                        let kind = match marker {
                            b'+' => protocol::Line::Status,
                            b'-' => protocol::Line::Server,
                            b':' => protocol::Line::Integer,
                            b'$' => protocol::Line::Bulk,
                            b'*' => protocol::Line::Array,
                            actual => {
                                let cause = protocol::Error::Marker {
                                    offset: end.count().get() - 1,
                                    actual,
                                };
                                break (Failure::Invalid(cause), end.consumed());
                            }
                        };
                        grammar.scan = end.get();
                        grammar.mode.line(kind, end, slot);
                        continue;
                    }
                    Mode::Line { kind, pending } => {
                        let line = match limit::Line::find(bytes, pending.start, grammar.scan, kind)
                        {
                            Ok(Some(line)) => line,
                            Ok(None) => {
                                if let Err(cause) = byte_max.check(bytes.len()) {
                                    break capacity(cause);
                                }
                                grammar.scan =
                                    bytes.len().saturating_sub(1).max(pending.start.get());
                                return Ok(None);
                            }
                            Err((offset, expected, actual)) => {
                                let end = match byte_max.next(offset) {
                                    Ok(end) => end,
                                    Err(cause) => break capacity(cause),
                                };
                                let cause = protocol::Error::Terminator {
                                    offset: end.count().get() - 1,
                                    expected,
                                    actual,
                                };
                                break (Failure::Invalid(cause), end.consumed());
                            }
                        };
                        let (end, body) = match byte_max.line(line) {
                            Ok(line) => line,
                            Err(cause) => break capacity(cause),
                        };
                        let slot = pending.slot;
                        let line = line.value();
                        let value = match kind {
                            protocol::Line::Status if line == b"OK" => Kind::Ok,
                            protocol::Line::Status => Kind::Status(Span::terminated(body)),
                            protocol::Line::Server => Kind::Error(Span::terminated(body)),
                            protocol::Line::Integer => match i64::parse(line) {
                                Ok(value) => Kind::Integer(value),
                                Err(cause) => break (number(kind, body, cause), end.consumed()),
                            },
                            protocol::Line::Bulk | protocol::Line::Array => {
                                match numeric::length(line) {
                                    Err(numeric::Error::Invalid(cause)) => {
                                        break (number(kind, body, cause), end.consumed());
                                    }
                                    Err(numeric::Error::Negative(-1)) => Kind::Nil,
                                    Err(numeric::Error::Negative(actual)) => {
                                        let cause = protocol::Error::Length { line: kind, actual };
                                        break (Failure::Invalid(cause), end.consumed());
                                    }
                                    Ok(count) if matches!(kind, protocol::Line::Bulk) => {
                                        let finish = match byte_max.body(end, count) {
                                            Ok(finish) => finish,
                                            Err(cause) => {
                                                break (
                                                    Failure::FrameCapacity(cause),
                                                    end.consumed(),
                                                );
                                            }
                                        };
                                        grammar.mode.bulk(finish, slot);
                                        continue;
                                    }
                                    Ok(count) => match node_max.array(slot, count) {
                                        Err(cause) => {
                                            break (Failure::ValueCapacity(cause), end.consumed());
                                        }
                                        Ok(None) => Kind::Array(0),
                                        Ok(Some(declared)) => {
                                            let Some(vacant) = grammar.left.vacancy() else {
                                                let cause = protocol::Error::Depth {
                                                    actual: limit::OVER_DEPTH,
                                                    maximum: limit::DEPTH,
                                                    declared,
                                                };
                                                break (Failure::Invalid(cause), end.consumed());
                                            };
                                            builder.try_push(
                                                slot,
                                                Kind::Array(declared.get()).into(),
                                            )?;
                                            vacant.insert(declared);
                                            grammar.mode = Mode::Marker(end);
                                            continue;
                                        }
                                    },
                                }
                            }
                        };
                        (end, slot, value.into())
                    }
                    Mode::Bulk { end, slot } => {
                        let offset = end.stop();
                        let Some(&[cr, lf]) = bytes.get(offset as usize..end.get()) else {
                            return Ok(None);
                        };
                        if cr != b'\r' || lf != b'\n' {
                            let (offset, expected, actual) = if cr != b'\r' {
                                (offset, b'\r', cr)
                            } else {
                                (offset + 1, b'\n', lf)
                            };
                            let cause = protocol::Error::Terminator {
                                offset,
                                expected,
                                actual,
                            };
                            break (Failure::Invalid(cause), end.consumed());
                        }
                        (end.end(), slot, Kind::Bulk(Span::terminated(end)).into())
                    }
                };
                builder.try_push(slot, value)?;
                loop {
                    let Some(left) = grammar.left.last_mut() else {
                        let root = if builder.declared == 0 {
                            value
                        } else {
                            Kind::Array(builder.declared).into()
                        };
                        break 'complete (end.consumed(), root, slot);
                    };
                    if let Some(next) = NonZero::<u32>::new(left.get() - 1) {
                        *left = next;
                        grammar.mode = Mode::Marker(end);
                        break;
                    }
                    grammar.left.pop();
                }
            };
            parser.reset();
            reject(port, failure, id, state, close, driver);
            break 'consume (count, true);
        };
        let storage = builder.storage;
        builder.phase = storage::Phase::Idle;
        let mut tail = builder.tail.take();
        let extent = builder.retained;
        builder.len = 0;
        builder.declared = 0;
        builder.retained = 0;
        parser.state.reset();

        let failure = 'dispatch: {
            if !can_read(&close.status()) {
                storage.tapes.release(tail);
                break 'dispatch None;
            }
            let mut retained = MaybeUninit::uninit();
            match state.phase() {
                Phase::Init(step) => {
                    let kind = match root.parts() {
                        (Tag::Integer, actual) if step == Step::Eval => {
                            if actual == expected {
                                state.advance_init(step);
                            } else {
                                start::fail(
                                    port,
                                    client::Failure::InitReply(init::Mismatch { expected, actual }),
                                    id,
                                    close,
                                    driver,
                                );
                            }
                            break 'dispatch None;
                        }
                        (Tag::Ok, _) if step != Step::Eval => {
                            state.advance_init(step);
                            break 'dispatch None;
                        }
                        (Tag::Error, _) => init::Kind::Rejected,
                        _ => init::Kind::Unexpected,
                    };
                    // SAFETY: the grammar consumed this prefix of the same source.
                    let frame = match unsafe {
                        retain(&*source, bytes, 0..count.get(), budget, &mut retained)
                    } {
                        Ok(frame) => frame.into_inner(),
                        Err(error) => break 'dispatch Some(error),
                    };
                    storage.tapes.release(tail);
                    close.request(close::Directive::permanent(close::Reason::Protocol));
                    port.fail(
                        id,
                        client::Recorded::Handshake(init::Failure {
                            step,
                            kind,
                            frame: Ok(frame),
                        }),
                        driver.region_token(),
                    );
                }
                Phase::Ready => {
                    let range = root.retained(extent).range();
                    let mut frame = if range.end == 0 {
                        None
                    } else {
                        // SAFETY: this root or child extent belongs to the same validated input.
                        match unsafe { retain(&*source, bytes, range, budget, &mut retained) } {
                            Ok(frame) => Some(frame.into_inner()),
                            Err(error) => break 'dispatch Some(error),
                        }
                    };
                    let amount = usage::Counted::new(count.get() as u32, values);
                    // SAFETY: this grammar completed the root and charged its original tape.
                    if unsafe {
                        frame::raw::publish(
                            port,
                            (root, amount, storage),
                            (&mut frame, &mut tail),
                            id,
                            state,
                            close,
                            driver,
                        )
                    }
                    .is_pending()
                    {
                        *pending = response::raw::Pending::Blocked(frame::raw::Pending {
                            root,
                            frame,
                            tail,
                            amount,
                            storage,
                        });
                        break 'consume (count, false);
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
            None
        };
        if failure.is_some() {
            storage.tapes.release(tail);
        }
        if root.children().is_some() {
            storage.release();
        }
        if let Some(cause) = failure {
            port.fail_reply(
                client::Failure::ResponseRetention(cause),
                id,
                state,
                close,
                driver,
            );
        }
        (count, true)
    };
    // SAFETY: the complete or rejected prefix was admitted in this unchanged input.
    unsafe { buffer::raw::Input::from(source).prefix::<{ transfer::MAX_BYTES as u32 }>(0, count) }
        .commit();
    Ok(Some(again))
}
