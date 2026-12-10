use crate::{
    Port, client, init,
    port::{app::reply::reject, routes::Access},
    protocol::{
        self, Phase, Sideband,
        parser::{
            Delivery, Kind, Parser, Span, Tape,
            frame::{self, Step},
            state::Mode,
            storage::{self, sealed::Tag},
        },
    },
};
use cartel_core::{
    memory,
    reply::{order::Cutoff, usage},
};
use dope::{
    core::{
        driver::{self, route},
        io::transfer,
    },
    manifold::{
        app::receive,
        client::{
            close::{self, Request as _},
            conn,
            session::response,
        },
        network::wire::{self, receive::Policy},
    },
};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident, storage::Shared},
    mem::slot,
};
use std::mem;

mod grammar;

fn is_resp3(tape: Tape<'_>, count: u32, bytes: &[u8]) -> bool {
    let mut cursor = tape.cursor(count);
    while let Some(key) = tape.pop(&mut cursor) {
        tape.skip::<false>(&mut cursor, key.children());
        let Some(value) = tape.pop(&mut cursor) else {
            break;
        };
        if let Kind::Bulk(name) | Kind::Status(name) = key.kind()
            && bytes.get(name.range()) == Some(b"proto".as_slice())
        {
            return matches!(value.kind(), Kind::Integer(3));
        }
        tape.skip::<false>(&mut cursor, value.children());
    }
    false
}

pub(super) fn received<'d, W: wire::Spec, const FRESH: bool>(
    state: &mut protocol::ConnState<'_, '_, 'd>,
    (step, mut cutoff): (Option<Step>, Cutoff),
    prefix: bool,
    region: &region::Token<region::Identity<'d>>,
) {
    match state.phase() {
        Phase::Ready(lane) => {
            if !(FRESH && W::Receive::PRESERVES_RECEIPT) {
                // SAFETY: the receipt and lane belong to this same native connection.
                cutoff = unsafe { lane.live_cutoff::<true>(cutoff, region) };
            }
            state.cutoff = cutoff;
            if !prefix {
                state.advance();
            }
        }
        Phase::Init(expected) if !prefix && step != Some(expected) => {
            state.phase = Phase::Unsolicited
        }
        Phase::Advance(_) if !prefix => state.phase = Phase::Unsolicited,
        _ => {}
    }
}

/// The completed range belongs to the grammar's unchanged source bytes.
unsafe fn view<'a, 'd, S: hold::raw::Retain<'d> + ?Sized>(
    source: &'a S,
    bytes: &'a [u8],
    span: Span,
) -> buffer::View<'a, S> {
    unsafe { S::project(buffer::View::new(bytes.get_unchecked(span.range())), source) }
}

pub(super) fn retain<'out, 'd, S: hold::raw::Retain<'d> + ?Sized>(
    view: buffer::View<'_, S>,
    budget: &resident::Budget<'d>,
    out: &'out mut mem::MaybeUninit<Shared<resident::State<'d>>>,
) -> Result<slot::Occupied<'out, Shared<resident::State<'d>>>, hold::Error> {
    let out = slot::raw::Vacant::new(out);
    if view.is_empty() {
        return Ok(out.insert(Shared::new()));
    }
    S::try_hold(view, budget, memory::RETENTION, out)
}

type Input<'a, 'r, 's, 'd, S> = (
    &'a mut S,
    &'a mut Parser<'s, 'd>,
    &'a mut protocol::ConnState<'r, 's, 'd>,
    &'a mut response::raw::Pending<frame::raw::Pending<'s, 'd>>,
);

/// Reads input admitted by Retained while the connection is receiving.
pub(super) fn read<'s, 'd, const ID: u8>(
    (source, parser, state, pending): Input<
        '_,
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
    let (count, again) = 'consume: {
        let (count, root, values) = loop {
            match grammar::read(
                parser,
                &mut state.sideband,
                bytes,
                port.codec.frame,
                port.codec.values,
            )? {
                grammar::Packet::Partial => return Ok(None),
                grammar::Packet::PushStart => {
                    state.sideband = if matches!(
                        port.routes.bound(id),
                        Some((_, Some(Access::Subscribing | Access::Subscriber)))
                    ) {
                        Sideband::Push
                    } else {
                        Sideband::Ignore
                    };
                }
                grammar::Packet::Complete(count, root, values) => break (count, root, values),
                grammar::Packet::Rejected(failure, count) => {
                    state.sideband = Sideband::Reply;
                    parser.reset();
                    reject(port, failure, id, state, close, driver);
                    break 'consume (count, true);
                }
            }
        };
        let (grammar, builder) = (&mut parser.state, &mut parser.builder);
        let extent = mem::replace(&mut builder.retained, Span(0));
        grammar.mode = Mode::Start;
        let sideband = mem::take(&mut state.sideband);
        let Some(root) = root.filter(|_root| sideband != Sideband::Ignore) else {
            if count.get() as usize != bytes.len() {
                state.advance();
            }
            break 'consume (count, true);
        };
        let storage = builder.storage;
        let mut ends = builder.ends.take();

        let result = (|| {
            match state.phase() {
                Phase::Init(step) => {
                    let tapes = &storage.tapes;
                    let kind = match root.kind() {
                        Kind::Integer(actual) if step == Step::Eval => {
                            if actual != expected {
                                port.fail_reply(
                                    client::Failure::InitReply(init::Mismatch { expected, actual }),
                                    id,
                                    close::Directive::permanent(close::Reason::Protocol),
                                    close,
                                    driver,
                                );
                                return Ok(true);
                            }
                            None
                        }
                        Kind::Map(_)
                            if step == Step::Hello
                                && is_resp3(tapes.finish(ends.take()), values.get() - 1, bytes) =>
                        {
                            None
                        }
                        Kind::Ok if !matches!(step, Step::Eval | Step::Hello) => None,
                        Kind::Error(_) => Some(init::Kind::Rejected),
                        _ => Some(init::Kind::Unexpected),
                    };
                    if let Some(kind) = kind {
                        let mut retained = mem::MaybeUninit::uninit();
                        // SAFETY: the grammar consumed this prefix of the same source.
                        let view = unsafe { view(&*source, bytes, Span::extent(0, count.get())) };
                        let frame = retain(view, budget, &mut retained)?.into_inner();
                        tapes.release(ends.as_ref());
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
                    } else {
                        state.advance_init(step);
                    }
                }
                Phase::Ready(_) => {
                    let bound = port.routes.bound(id);
                    let delivery = if sideband == Sideband::Push {
                        match &bound {
                            Some((_, Some(Access::Subscriber))) => Delivery::Push,
                            Some((_, Some(Access::Subscribing))) => {
                                let tape = storage.tapes.finish(ends.take());
                                let ack = matches!(root.tag(), Tag::Array)
                                    && root.payload() == 3
                                    && tape.pop(&mut tape.cursor(values.get() - 1)).is_some_and(
                                        |node| {
                                            matches!(node.tag(), Tag::Bulk | Tag::Status)
                                                && bytes.get(Span(node.payload()).range())
                                                    == Some(b"subscribe".as_slice())
                                        },
                                    );
                                if !ack {
                                    port.fail_reply(
                                        client::Failure::UnexpectedResponse,
                                        id,
                                        close::Directive::reconnect(close::Reason::Protocol),
                                        close,
                                        driver,
                                    );
                                    return Ok(true);
                                }
                                ends = tape.into_ends();
                                Delivery::Subscribe
                            }
                            _ => {
                                storage.tapes.release(ends.as_ref());
                                return Ok(true);
                            }
                        }
                    } else {
                        Delivery::Reply
                    };
                    let span = if values.get() > 1 {
                        Span::extent(0, extent.parts().1)
                    } else {
                        extent
                    };
                    let mut retained = mem::MaybeUninit::uninit();
                    // SAFETY: the parser admitted this extent before completing the response.
                    let input = (unsafe { view(&*source, bytes, span) }, budget);
                    let mut parsed = frame::raw::Parsed {
                        root,
                        amount: usage::Counted::new(count.get(), values),
                        storage,
                        delivery,
                    };
                    // SAFETY: this root's extent and tape belong to the admitted input.
                    if unsafe {
                        parsed.publish(
                            (port, bound),
                            (&mut retained, &mut ends),
                            input,
                            (id, state),
                            close,
                            driver,
                        )
                    }?
                    .is_pending()
                    {
                        pending.clear().write(frame::raw::Pending {
                            parsed,
                            frame: retained,
                            ends: ends.take(),
                        });
                        // SAFETY: this idle slot now owns the initialized pending reply.
                        unsafe { pending.assume_block() };
                        return Ok(false);
                    }
                }
                phase @ (Phase::Offline | Phase::Advance(_) | Phase::Unsolicited) => {
                    port.fail_reply(
                        client::Failure::UnexpectedResponse,
                        id,
                        close::Directive::with_policy(close::Reason::Protocol, phase.on_invalid()),
                        close,
                        driver,
                    );
                    storage.tapes.release(ends.as_ref());
                }
            }
            Ok(true)
        })();
        if matches!(result, Ok(false)) {
            break 'consume (count, false);
        }
        if result.is_err() {
            storage.tapes.release(ends.as_ref());
        }
        if values.get() > 1 {
            storage.release();
        }
        if let Err(cause) = result {
            port.fail_reply(
                client::Failure::ResponseRetention(cause),
                id,
                close::Directive::reconnect(receive::Failure::Hold(cause).into()),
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
