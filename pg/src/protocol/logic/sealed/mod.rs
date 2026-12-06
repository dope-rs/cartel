use crate::{
    port::{self, Instance, config::FRAME_HEADER_BYTES, notify, replies, sessions::Shared},
    protocol::{
        Reason, Wire, frame,
        logic::{State, payloads, state::Phase},
    },
    reply,
};
use cartel_core::reply::{input, usage};
use dope::{core::io::transfer::MAX_BYTES, manifold::client::session::response};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident, write::consume::scope},
    depot,
};
use std::num::NonZero;

pub(super) mod pending;
use pending::Pending;

pub(super) fn cancel<'d, I: Instance, const ID: u8>(
    state: &State<'_, 'd, I, ID>,
    shared: &Shared<'d, ID, I::Policy>,
    token: &mut region::Token<region::Identity<'d>>,
) {
    let Phase::Sasl { scram } = &state.phase else {
        return;
    };
    // SAFETY: this connection's SASL phase retains the slot admitted by its own Port.
    let slot = unsafe { depot::raw::Proof::new((&shared.scram, scram.slot)) };
    if let Some(next) = port::raw::Scram::cancel(slot, token) {
        shared.wake(next);
    }
}

pub(super) fn notification<'d>(
    bytes: Wire<'_>,
    budget: &resident::Budget<'d>,
    queue: &notify::Queue<'d>,
    token: &mut region::Token<region::Identity<'d>>,
) -> Result<(), crate::Error> {
    let Some((pid, body)) = bytes.split_array::<4>() else {
        return Err(crate::Error::Protocol(Reason::NotificationTruncated {
            actual: bytes.length(),
        }));
    };
    let channel = payloads::channel_len(body)?;
    // SAFETY: the unchanged bounded body contains exactly two NUL-terminated
    // UTF-8 fields, with the channel occupying its first `channel` bytes.
    let fields = unsafe {
        reply::raw::Fields::new(body.as_slice(), [0..channel, channel + 1..body.len() - 1])
    };
    queue.try_push(fields, u32::from_be_bytes(*pid), budget, token)
}

type Selected<'a, S> = buffer::raw::Input<&'a mut S, scope::Prefix<{ MAX_BYTES as u32 }>>;

pub(super) enum Read<'a, S> {
    Frame(u8, Selected<'a, S>),
    Wait(usize),
    Discard(Reason, Selected<'a, S>),
}

pub(super) fn read<'a, S: buffer::raw::Source>(
    codec: &frame::Codec,
    source: &'a mut S,
) -> Result<Read<'a, S>, scope::Error> {
    let bytes = source.as_ref();
    match frame::Codec::required(codec.max_frame_bytes, bytes) {
        Err((reason, discard)) => {
            let count = NonZero::<usize>::MIN.saturating_add(discard - 1);
            Ok(Read::Discard(
                reason,
                buffer::raw::Input::from(source).try_prefix(0, count)?,
            ))
        }
        Ok(count) if count as usize > bytes.len() => Ok(Read::Wait(count as usize)),
        Ok(count) => {
            // SAFETY: the same source contains the complete header and payload.
            // The codec's admitted frame limit is at most MAX_BYTES.
            let (tag, selected) = unsafe { frame::raw::complete(source, count as usize) };
            Ok(Read::Frame(tag, selected))
        }
    }
}

pub(super) fn collect<'a, 'd, S: buffer::raw::Source + hold::raw::Retain<'d>>(
    target: input::Collected<'_, '_, 'd, crate::ReplyRow<'d>, usage::Counted>,
    first: Selected<'a, S>,
    codec: &frame::Codec,
    data_row: bool,
    budget: &resident::Budget<'d>,
    headroom: usize,
) -> (Selected<'a, S>, Result<(), crate::Error>) {
    let (selected, rows) = frame::raw::collected(first, codec.max_frame_bytes, data_row);
    let payload = selected.view();
    let bytes = (payload.len() - rows.get() as usize * FRAME_HEADER_BYTES) as u32;
    let result = match target.reserve(usage::Counted::new(bytes, rows)) {
        Ok(mut slot) => {
            match replies::Row::try_retain::<_, true>(
                slot.get_mut(),
                payload,
                budget,
                bytes,
                headroom,
            ) {
                Ok(()) => {
                    // SAFETY: retention filled this slot with these exact counted frames.
                    unsafe { slot.assume_init() };
                    Ok(())
                }
                Err(error) => Err(crate::Error::ResponseRetention(error)),
            }
        }
        Err(usage::Acquire::Backpressure(cause)) => Err(crate::Error::ReplyCapacity(
            usage::Capacity::Unavailable(cause),
        )),
        Err(usage::Acquire::Capacity(cause)) => Err(crate::Error::ReplyCapacity(cause)),
    };
    (selected, result)
}

pub(super) fn single<'d, S: buffer::raw::Source + hold::raw::Retain<'d>>(
    target: input::Single<'_, '_, 'd, crate::ReplyRow<'d>, usage::Counted>,
    selected: &Selected<'_, S>,
    pending: &mut response::raw::Pending<Pending<'d>>,
    budget: &resident::Budget<'d>,
    headroom: usize,
) -> Result<(), crate::Error> {
    let payload = selected.view();
    let bytes = payload.len() as u32;
    match target.reserve(usage::Counted::new(bytes, NonZero::<u32>::MIN)) {
        Ok(mut slot) => {
            replies::Row::try_retain::<_, false>(slot.get_mut(), payload, budget, bytes, headroom)
                .map_err(crate::Error::ResponseRetention)?;
            // SAFETY: this slot contains the retained single body it reserved.
            unsafe { slot.assume_init() };
            Ok(())
        }
        Err(usage::Acquire::Backpressure(_)) => {
            Pending::try_retain(pending, payload, budget, bytes, headroom)
                .map_err(crate::Error::ResponseRetention)
        }
        Err(usage::Acquire::Capacity(cause)) => Err(crate::Error::ReplyCapacity(cause)),
    }
}
