use crate::{
    port::{Instance, config::HEADER_BYTES, notify, sessions::Shared},
    protocol::{
        Reason, Wire, frame,
        logic::{State, payloads, state::Phase},
    },
};
use cartel_core::{
    memory,
    reply::{input, usage},
};
use dope::{core::io::transfer::MAX_BYTES, manifold::client::session::response};
use o3::{
    base::cell::region,
    buffer::{
        self, hold,
        hold::limits,
        resident,
        write::consume::{Replay, Stored, scope},
    },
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
    if let Some(next) = shared.scram.cancel(&scram.slot, token) {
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
    let fields = payloads::notification(body)?;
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
        return Ok(Read::Wait(HEADER_BYTES));
    };
    match frame::Codec::length(codec.max_frame_bytes, header, bytes.len()) {
        Err((reason, discard)) => {
            let count = NonZero::<usize>::MIN.saturating_add(discard - 1);
            Ok(Read::Discard(
                reason,
                buffer::raw::Input::from(source).try_prefix(0, count)?,
            ))
        }
        Ok(count) => {
            let tag = header[0];
            let size = NonZero::<usize>::MIN.saturating_add(count.get() as usize - 1);
            match buffer::raw::Input::from(source).try_prefix(HEADER_BYTES, size) {
                Ok(selected) => Ok(Read::Frame(tag, selected)),
                Err(scope::Error::Range(short)) => Ok(Read::Wait(short.end())),
                Err(error) => Err(error),
            }
        }
    }
}

struct Frame<'a, 'd, S: hold::raw::Retain<'d>, const RUN: bool> {
    payload: &'a Replay<'a, S>,
    budget: &'a resident::Budget<'d, S::Payer>,
    bytes: u32,
    rows: NonZero<u32>,
    headroom: limits::Bound,
}

impl<'d, S: hold::raw::Retain<'d>, const RUN: bool> usage::Footprint for Frame<'_, 'd, S, RUN> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.bytes, self.rows)
    }
}

impl<'d, S: buffer::raw::Source + hold::raw::Retain<'d>, const RUN: bool>
    input::Record<crate::ReplyRow<'d>> for Frame<'_, 'd, S, RUN>
{
    type Error = hold::Error;

    fn try_write<'p, B>(
        self,
        out: slot::Vacant<'p, crate::ReplyRow<'d>, B>,
    ) -> Result<slot::Occupied<'p, crate::ReplyRow<'d>, B>, Self::Error> {
        let payload = self.payload;
        let budget = *self.budget;
        let stored = match NonZero::new(self.bytes as usize) {
            Some(length) if memory::RETENTION.can_share(length, &payload.view()) => {
                payload.try_retain(budget)?
            }
            Some(_) => match payload.try_share(budget, self.headroom) {
                Ok(Some(owner)) => owner,
                Ok(None) | Err(_) => payload.try_copy(budget)?,
            },
            None if RUN => payload.try_copy(budget)?,
            None => Stored::EMPTY,
        };
        Ok(out.insert(crate::ReplyRow::new(stored)))
    }
}

pub(super) fn collect<'a, 'd, S: buffer::raw::Source + hold::raw::Retain<'d>>(
    target: input::Collected<'_, '_, 'd, crate::ReplyRow<'d>, usage::Counted>,
    first: Selected<'a, S>,
    codec: &frame::Codec,
    budget: &resident::Budget<'d, S::Payer>,
    headroom: limits::Bound,
) -> (Selected<'a, S>, Result<(), crate::Error>) {
    let (series, rows) = frame::Codec::rows(codec.max_frame_bytes, first);
    let payload = series.replay();
    let result = match target.try_record(Frame::<_, true> {
        payload: &payload,
        budget,
        bytes: payload.view().len() as u32 - rows.get() * HEADER_BYTES as u32,
        rows,
        headroom,
    }) {
        Ok(result) => result.map_err(crate::Error::ResponseRetention),
        Err((_, usage::Acquire::Backpressure(cause))) => Err(crate::Error::ReplyCapacity(
            usage::Capacity::Unavailable(cause),
        )),
        Err((_, usage::Acquire::Capacity(cause))) => Err(crate::Error::ReplyCapacity(cause)),
    };
    (series.into_inner(), result)
}

pub(super) fn single<'d, S: buffer::raw::Source + hold::raw::Retain<'d>>(
    target: input::Single<'_, '_, 'd, crate::ReplyRow<'d>, usage::Counted>,
    selected: &Selected<'_, S>,
    pending: &mut response::Pending<Pending<'d>>,
    budget: &resident::Budget<'d, S::Payer>,
    headroom: limits::Bound,
) -> Result<(), crate::Error> {
    let payload = Replay::single(selected);
    match target.try_record(Frame::<_, false> {
        payload: &payload,
        budget,
        bytes: payload.view().len() as u32,
        rows: NonZero::<u32>::MIN,
        headroom,
    }) {
        Ok(result) => result,
        Err((frame, usage::Acquire::Backpressure(_))) => Pending::try_retain(pending, frame),
        Err((_, usage::Acquire::Capacity(cause))) => {
            return Err(crate::Error::ReplyCapacity(cause));
        }
    }
    .map_err(crate::Error::ResponseRetention)
}
