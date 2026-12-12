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
    buffer::{self, bytes::bounded, hold, hold::limits, resident, write::consume::scope},
    depot,
    mem::slot,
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
    let text = payloads::notification(body)?;
    // SAFETY: both strings are disjoint parts of this u32-bounded body.
    let fields = unsafe { reply::raw::Fields::new(text) };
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
    let Some(header) = bytes.first_chunk() else {
        return Ok(Read::Wait(FRAME_HEADER_BYTES));
    };
    match frame::Codec::length(codec.max_frame_bytes, header, bytes.len()) {
        Err((reason, discard)) => {
            let count = NonZero::<usize>::MIN.saturating_add(discard - 1);
            Ok(Read::Discard(
                reason,
                buffer::raw::Input::from(source).try_prefix(0, count)?,
            ))
        }
        Ok(count) if count.get() as usize > bytes.len() => Ok(Read::Wait(count.get() as usize)),
        Ok(count) => {
            let tag = header[0];
            // SAFETY: this unchanged source contains the frame; its admitted size includes the header.
            let selected =
                unsafe { buffer::raw::Input::from(source).prefix(FRAME_HEADER_BYTES, count) };
            Ok(Read::Frame(tag, selected))
        }
    }
}

pub(super) fn collect<'a, 'd, S: buffer::raw::Source + hold::raw::Retain<'d>>(
    target: input::Collected<'_, '_, 'd, crate::ReplyRow<'d>, usage::Counted>,
    first: Selected<'a, S>,
    codec: &frame::Codec,
    budget: &resident::Budget<'d, S::Payer>,
    headroom: limits::Bound,
) -> (Selected<'a, S>, Result<(), crate::Error>) {
    let (source, prefix) = first.into_parts();
    let count = prefix.count();
    let bytes = source.as_ref();
    let bytes = bytes.get(..MAX_BYTES).unwrap_or(bytes);
    let offset = count.get() as usize;
    // SAFETY: the first frame fits both this source and MAX_BYTES.
    let tail = unsafe { Wire::from_raw(bounded::raw::Input::new(bytes.get_unchecked(offset..))) };
    let (left, rows) = frame::Codec::rows(codec.max_frame_bytes, tail);
    // SAFETY: the prefix grew by complete frames within MAX_BYTES.
    let end = unsafe { NonZero::new_unchecked((bytes.len() - left) as u32) };
    // SAFETY: the positive first count only grew by complete frames in that bounded slice.
    let selected = unsafe { buffer::raw::Input::from(source).prefix(0, end) };
    let payload = selected.view();
    let bytes = (payload.len() - rows.get() as usize * FRAME_HEADER_BYTES) as u32;
    let result = match target.reserve(usage::Counted::new(bytes, rows)) {
        Ok(mut slot) => {
            match replies::Row::try_retain::<_, true, _>(
                slot::Vacant::new(slot.get_mut()),
                payload,
                budget,
                bytes,
                headroom,
            )
            .map(slot::Occupied::detach)
            {
                Ok(_) => {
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
    budget: &resident::Budget<'d, S::Payer>,
    headroom: limits::Bound,
) -> Result<(), crate::Error> {
    let payload = selected.view();
    let bytes = payload.len() as u32;
    match target.reserve(usage::Counted::new(bytes, NonZero::<u32>::MIN)) {
        Ok(mut slot) => {
            replies::Row::try_retain::<_, false, _>(
                slot::Vacant::new(slot.get_mut()),
                payload,
                budget,
                bytes,
                headroom,
            )
            .map_err(crate::Error::ResponseRetention)?
            .detach();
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
