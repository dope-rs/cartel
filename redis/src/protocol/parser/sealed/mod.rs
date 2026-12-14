use crate::{
    Port, client, init,
    port::{Stop, app::reply::reject, routes::Access},
    protocol::{
        self, Phase, Sideband,
        parser::{
            Delivery, Kind, Parser, Span, Tape,
            frame::{Step, record},
            state::Mode,
            storage::{self, sealed::Tag},
        },
    },
};
use cartel_core::{memory, reply::usage};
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
use std::{mem, num::NonZero, task::Poll};

mod grammar;

fn is_resp3(tape: &Tape<'_>, count: u32, bytes: &[u8]) -> bool {
    let mut cursor = tape.cursor().with_state(count);
    while let Some(key) = super::pop(&mut cursor.walk()) {
        super::skip::<false, _>(cursor.walk(), key.children());
        let Some(value) = super::pop(&mut cursor.walk()) else {
            break;
        };
        if let Kind::Bulk(name) | Kind::Status(name) = key.kind()
            && bytes.get(name.range()) == Some(b"proto".as_slice())
        {
            return matches!(value.kind(), Kind::Integer(3));
        }
        super::skip::<false, _>(cursor.walk(), value.children());
    }
    false
}

pub(super) fn received<'d, W: wire::Spec, const FRESH: bool, const ID: u8>(
    state: &mut protocol::ConnState<'_, '_, 'd, ID>,
    (step, mut cutoff): (Option<Step>, protocol::Cutoff<'d, ID>),
    prefix: bool,
    region: &region::Token<region::Identity<'d>>,
) {
    match state.phase() {
        Phase::Ready(lane) => {
            if !(FRESH && W::Receive::PRESERVES_RECEIPT) {
                cutoff = lane.saved_cutoff(cutoff, region);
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

pub(super) fn retain<'out, 'd, S: hold::raw::Retain<'d> + ?Sized>(
    view: buffer::View<'_, S>,
    budget: &resident::Budget<'d, S::Payer>,
    out: &'out mut mem::MaybeUninit<Shared<resident::State<'d>>>,
) -> Result<slot::Occupied<'out, Shared<resident::State<'d>>>, hold::Error> {
    let out = slot::Vacant::new(out);
    if view.is_empty() {
        return Ok(out.insert(Shared::new()));
    }
    view.try_hold(*budget, memory::RETENTION, out)
}

type Input<'a, 'r, 's, 'd, S, const ID: u8> = (
    &'a mut Parser<'s, 'd, S>,
    &'a mut (),
    &'a mut protocol::ConnState<'r, 's, 'd, ID>,
    &'a mut response::Pending<record::Pending<'s, 'd>>,
);

/// Reads input admitted by Retained while the connection is receiving.
pub(super) fn read<'s, 'd, S: hold::raw::Retain<'d> + buffer::raw::Consume, const ID: u8>(
    (parser, _, state, pending): Input<'_, '_, 's, 'd, S, ID>,
    port: &Port<'s, 'd, ID>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    budget: &resident::Budget<'d, S::Payer>,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
    expected: i64,
) -> Result<Option<bool>, receive::Failure> {
    use o3::mem::raw::Storage;

    let (count, packet) = loop {
        match grammar::read(
            &mut parser.state,
            &mut parser.builder,
            &mut state.sideband,
            parser.source.as_ref(),
            port.codec.frame,
            port.codec.values,
        ) {
            Ok(grammar::Packet::Partial) => return Ok(None),
            Ok(grammar::Packet::PushStart) => {
                state.sideband = if matches!(
                    port.routes.bound(id),
                    Some((_, Some(Access::Subscribing | Access::Subscriber)))
                ) {
                    Sideband::Push
                } else {
                    Sideband::Ignore
                };
            }
            Ok(grammar::Packet::Complete(count, root, values)) => {
                break (count, Some((root, values)));
            }
            Ok(grammar::Packet::Rejected(failure, count)) => {
                state.sideband = Sideband::Reply;
                parser.reset();
                reject(port, failure, id, state, close, driver);
                break (count, None);
            }
            Err(shortage) => {
                if matches!(shortage, storage::Error::Blocked)
                    && let Some(target) = port.routes.target(id)
                {
                    match parser.builder.wait(id, target) {
                        Ok(()) => {
                            *pending = response::Pending::InputBlocked;
                            return Ok(Some(false));
                        }
                        Err(cause) => port.activity.record_stop(Stop::ParserWait(cause)),
                    }
                }
                return Err(receive::Failure::ParseCapacity);
            }
        }
    };
    let len = NonZero::<usize>::MIN.saturating_add(count.get() as usize - 1);
    let prefix = buffer::raw::Input::from(&mut parser.source)
        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, len)
        .map_err(receive::Failure::Input)?;
    let again = 'consume: {
        let Some((root, values)) = packet else {
            break 'consume true;
        };
        let (grammar, builder) = (&mut parser.state, &mut parser.builder);
        let extent = mem::replace(&mut builder.retained, Span(0));
        grammar.mode = Mode::Start;
        let sideband = mem::take(&mut state.sideband);
        let Some(root) = root.filter(|_root| sideband != Sideband::Ignore) else {
            if prefix.left() != 0 {
                state.advance();
            }
            break 'consume true;
        };
        let wire = prefix.view();
        let bytes = wire.as_slice();
        let storage = builder.storage;
        let mut ends = mem::replace(&mut builder.ends, storage.tapes.chain());

        let result = (|| {
            match state.phase() {
                Phase::Init(step) => {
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
                            if step == Step::Hello && is_resp3(&ends, values.get() - 1, bytes) =>
                        {
                            None
                        }
                        Kind::Ok if !matches!(step, Step::Eval | Step::Hello) => None,
                        Kind::Error(_) => Some(init::Kind::Rejected),
                        _ => Some(init::Kind::Unexpected),
                    };
                    if let Some(kind) = kind {
                        let mut retained = mem::MaybeUninit::uninit();
                        let frame = retain(wire, budget, &mut retained)?.into_inner();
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
                        state.phase = Phase::Advance(step);
                    }
                }
                Phase::Ready(_) => {
                    let bound = port.routes.bound(id);
                    let delivery = if sideband == Sideband::Push {
                        match &bound {
                            Some((_, Some(Access::Subscriber))) => Delivery::Push,
                            Some((_, Some(Access::Subscribing))) => {
                                let ack = matches!(root.tag(), Tag::Array)
                                    && root.payload() == 3
                                    && matches!(
                                        ends.cursor().next(),
                                        Some((Tag::Bulk | Tag::Status, raw))
                                            if bytes.get(Span(raw).range()) == Some(b"subscribe".as_slice())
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
                                Delivery::Subscribe
                            }
                            _ => return Ok(true),
                        }
                    } else {
                        Delivery::Reply
                    };
                    let span = if values.get() > 1 {
                        Span::extent(0, extent.parts().1)
                    } else {
                        extent
                    };
                    let Some(view) = wire.get(span.range()) else {
                        unreachable!("span")
                    };
                    let mut retained = Storage::new(());
                    let parsed = record::Parsed {
                        root,
                        amount: usage::Counted::new(count.get(), values),
                        storage,
                        delivery,
                    };
                    if parsed
                        .publish(
                            (port, bound),
                            (&mut retained, &mut ends),
                            (view, budget),
                            (id, state),
                            close,
                            driver,
                        )?
                        .is_pending()
                    {
                        *pending = response::Pending::Value(
                            Poll::Pending,
                            record::Pending {
                                parsed,
                                frame: retained,
                                ends,
                            },
                        );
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
                }
            }
            Ok(true)
        })();
        if matches!(result, Ok(false)) {
            break 'consume false;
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
        true
    };
    prefix.commit();
    Ok(Some(again))
}
