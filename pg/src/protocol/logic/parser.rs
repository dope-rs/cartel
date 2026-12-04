use dope::manifold::network::conn::egress::metadata::Queue;
use crate::{
    port::{
        Instance, config,
        ready::entries::Entry,
        replies::{self, Kind, Tag},
    },
    protocol::{
        Length, Reason, Wire, frame,
        logic::{Pending, Session, State, drain, payloads, startup, state},
        messages,
    },
};
use cartel_core::reply::{self, input::Target, order::Front, usage};
use dope::{
    core::{
        driver::{self, route::KeyTag, schedule::{app::Work, ready}},
        io::transfer,
    },
    manifold::{
        app::receive,
        client::{
            app,
            close::{self, Request as _},
            conn,
            session::{
                self,
                response::{self, work},
            },
        },
        network::{
            conn::egress,
            wire,
        },
    },
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{self, bytes::bounded, resident, write::consume::scope},
    depot,
};
use std::num;

impl<'port, 'd: 'port, I: Instance, const ID: u8>
    session::Observation<'d, Self, State<I>, KeyTag<ID>> for Session<'port, 'd, I, ID>
{
    type Receipt = ();

    fn inbound(
        app: &Self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &State<I>,
        idle: Positive,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        match &state.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => app::Inbound::Awaiting(idle),
            _ if app.port.is_idle::<true>(id, token) => app::Inbound::Quiescent,
            _ => app::Inbound::Awaiting(idle),
        }
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> session::Parser<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn clear_send(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &State<I>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        if self.port.shared.connection(id).is_none() {
            return egress::Cleared::Done;
        }
        self.port
            .requests
            .lane(reply::raw::LaneIndex::from_conn(id.lane()))
            .clear(
                work,
                driver.region_token(),
                &self.port.shared.signals.egress,
            )
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &mut State<I>,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.port
            .shared
            .reconnect(id, crate::Error::Connection(reason));
    }

    type Observation = Self;
    type Codec = frame::Codec;
    type Pending = Pending<'d>;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
        id: conn::Id<'d, KeyTag<ID>>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        sink: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let port = self.port;
        let codec = &self.codec;
        let parsed: Result<(), scope::Error> = 'parse: {
            use messages::Be;
            use state::Phase;

            let (source, _, state, pending) = conn.parts();
            let bytes = source.as_ref();
            let len = match frame::Codec::required(codec.max_frame_bytes, bytes) {
                Ok(len) => len as usize,
                Err((reason, discard)) => {
                    let selected =
                        match buffer::raw::Input::from(source)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                0,
                                num::NonZero::<usize>::MIN.saturating_add(discard - 1),
                            ) {
                            Ok(selected) => selected,
                            Err(error) => break 'parse Err(error),
                        };
                    state.fail(
                        &port.shared,
                        id,
                        driver.region_token(),
                        crate::Error::Protocol(reason),
                    );
                    selected.commit();
                    break 'parse Ok(());
                }
            };
            if len > bytes.len() {
                return conn.wait(Some(len));
            }
            // SAFETY: required is at least five; the complete input contains this tag.
            let typ = unsafe { *bytes.get_unchecked(0) };
            let input = buffer::raw::Input::from(source);
            let (selected, result) = match (typ, &state.phase) {
                (Be::DATA_ROW, Phase::Ready(entry))
                | (Be::COPY_DATA, Phase::CopyOutActive(entry))
                    if matches!(state.progress, state::Progress::Running) =>
                'row: {
                    let entry = Entry::from_source(unsafe {
                        depot::raw::Proof::new((&port.shared, *entry))
                    });
                    let batch = state.batch;
                    let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
                    let mut current = queue.ordered();
                    let result = match Tag::current(current.tag(), batch) {
                        Err(error) => Err(error),
                        Ok(None) => Err(crate::Error::Protocol(Reason::RowEmpty)),
                        Ok(Some(tag)) if matches!(tag.kind(), Kind::Sync(_)) => {
                            match current.front() {
                                Front::Detached => Ok(()),
                                Front::Open | Front::Denied => {
                                    Err(crate::Error::Protocol(Reason::CommandData))
                                }
                                Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                            }
                        }
                        Ok(Some(_)) => match current.input() {
                            Ok(Target::Collected(target)) => {
                                let (end, rows) = if typ == Be::DATA_ROW {
                                    let bytes = input.as_parts().0.as_ref();
                                    let bytes = match bytes.get(..transfer::MAX_BYTES) {
                                        Some(prefix) => prefix,
                                        None => bytes,
                                    };
                                    // SAFETY: the complete first frame was admitted within MAX_BYTES.
                                    let tail = unsafe { bytes.get_unchecked(len..) };
                                    // SAFETY: this suffix retains the admitted native input extent.
                                    let tail =
                                        Wire::from_raw(unsafe { bounded::raw::Input::new(tail) });
                                    let (rest, rows) =
                                        frame::Codec::rows(codec.max_frame_bytes, tail);
                                    (bytes.len() - rest, rows)
                                } else {
                                    (len, num::NonZero::<u32>::MIN)
                                };
                                let selected = match input
                                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                        0,
                                        num::NonZero::<usize>::MIN.saturating_add(end - 1),
                                    ) {
                                    Ok(selected) => selected,
                                    Err(error) => break 'parse Err(error),
                                };
                                let bytes =
                                    (end - rows.get() as usize * config::FRAME_HEADER_BYTES) as u32;
                                let payload = selected.view();
                                let result = match target.reserve(usage::Counted::new(bytes, rows))
                                {
                                    Ok(mut slot) => match replies::Row::try_retain::<_, true>(
                                        slot.get_mut(),
                                        payload,
                                        budget,
                                        bytes,
                                        port.retention_headroom,
                                    ) {
                                        Ok(()) => {
                                            // SAFETY: the initialized row retains these complete frames.
                                            // The slot owns their admitted body bytes and row count.
                                            unsafe { slot.assume_init() };
                                            Ok(())
                                        }
                                        Err(error) => {
                                            drop(slot);
                                            Err(crate::Error::ResponseRetention(error))
                                        }
                                    },
                                    Err(usage::Acquire::Backpressure(cause)) => {
                                        Err(crate::Error::ReplyCapacity(
                                            usage::Capacity::Unavailable(cause),
                                        ))
                                    }
                                    Err(usage::Acquire::Capacity(cause)) => {
                                        Err(crate::Error::ReplyCapacity(cause))
                                    }
                                };
                                break 'row (selected, result);
                            }
                            Ok(Target::Single(target)) => {
                                let selected = match input
                                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                        config::FRAME_HEADER_BYTES,
                                        num::NonZero::<usize>::MIN.saturating_add(len - 1),
                                    ) {
                                    Ok(selected) => selected,
                                    Err(error) => break 'parse Err(error),
                                };
                                let bytes = (len - config::FRAME_HEADER_BYTES) as u32;
                                let payload = selected.view();
                                let amount = usage::Counted::new(bytes, num::NonZero::<u32>::MIN);
                                let reserved = target.reserve(amount);
                                let result = match reserved {
                                    Ok(mut slot) => match replies::Row::try_retain::<_, false>(
                                        slot.get_mut(),
                                        payload,
                                        budget,
                                        bytes,
                                        port.retention_headroom,
                                    ) {
                                        Ok(()) => {
                                            // SAFETY: the initialized row retains this one admitted body;
                                            // the slot owns its exact byte count and one row.
                                            unsafe { slot.assume_init() };
                                            Ok(())
                                        }
                                        Err(error) => {
                                            drop(slot);
                                            Err(crate::Error::ResponseRetention(error))
                                        }
                                    },
                                    Err(usage::Acquire::Backpressure(_)) => {
                                        drop(reserved);
                                        drop(queue);
                                        match Pending::try_retain(
                                            pending.clear(),
                                            payload,
                                            budget,
                                            bytes,
                                            port.retention_headroom,
                                        ) {
                                            Ok(()) => {
                                                selected.commit();
                                                // SAFETY: retention initialized the final Idle P.
                                                // Input cleanup leaves that initialized field unchanged.
                                                unsafe { conn.direct().assume_block() };
                                            }
                                            Err(error) => {
                                                state.fail(
                                                    &port.shared,
                                                    id,
                                                    driver.region_token(),
                                                    crate::Error::ResponseRetention(error),
                                                );
                                                selected.commit();
                                                conn.direct();
                                            }
                                        }
                                        return Ok(true);
                                    }
                                    Err(usage::Acquire::Capacity(cause)) => {
                                        Err(crate::Error::ReplyCapacity(cause))
                                    }
                                };
                                break 'row (selected, result);
                            }
                            Ok(Target::Discard) => Ok(()),
                            Err(front) => match front {
                                Front::Detached => Ok(()),
                                Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
                                Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                                Front::Open => Err(crate::Error::ReplyFront(front)),
                            },
                        },
                    };
                    let selected = match input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                        config::FRAME_HEADER_BYTES,
                        num::NonZero::<usize>::MIN.saturating_add(len - 1),
                    ) {
                        Ok(selected) => selected,
                        Err(error) => break 'parse Err(error),
                    };
                    (selected, result)
                }
                (typ, phase) => {
                    let selected = match input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                        config::FRAME_HEADER_BYTES,
                        num::NonZero::<usize>::MIN.saturating_add(len - 1),
                    ) {
                        Ok(selected) => selected,
                        Err(error) => break 'parse Err(error),
                    };
                    let result = match (typ, phase) {
                        (
                            Be::READY_FOR_QUERY,
                            Phase::Ready(entry)
                            | Phase::CopyInActive(entry)
                            | Phase::CopyOutActive(entry),
                        ) => {
                            let entry = Entry::from_source(unsafe {
                                depot::raw::Proof::new((&port.shared, *entry))
                            });
                            let status = state.ready_status(
                                port,
                                id,
                                driver.region_token(),
                                frame::Payload(selected.view()).wire(),
                                entry,
                            );
                            let status = match status {
                                Ok(status) => status,
                                Err(error) => {
                                    state.fail(&port.shared, id, driver.region_token(), error);
                                    selected.commit();
                                    break 'parse Ok(());
                                }
                            };
                            selected.commit();
                            conn.direct();
                            let (_, _, state, pending) = conn.parts();
                            match drain::try_settle::<true, _, ID>(
                                port, id, state, driver, status, work,
                            ) {
                                Ok(true) => {}
                                Ok(false) => Pending::ready(pending, status),
                                Err(error) => {
                                    state.fail(&port.shared, id, driver.region_token(), error)
                                }
                            }
                            return Ok(true);
                        }
                        (Be::ERROR_RESPONSE, _) => startup::server_error(
                            state,
                            port,
                            id,
                            driver,
                            frame::Payload(selected.view()),
                            pending,
                            budget,
                        ),
                        (
                            Be::NOTIFICATION_RESPONSE,
                            Phase::Ready(_) | Phase::CopyInActive(_) | Phase::CopyOutActive(_),
                        ) => payloads::notification(
                            frame::Payload(selected.view()).wire(),
                            budget,
                            &port.shared.notifications,
                            driver.region_token(),
                        ),
                        _ => {
                            startup::control(
                                state,
                                port,
                                id,
                                sink,
                                driver,
                                typ,
                                frame::Payload(selected.view()).wire(),
                            );
                            Ok(())
                        }
                    };
                    if let Err(error) = result {
                        state.fail(&port.shared, id, driver.region_token(), error);
                    }
                    selected.commit();
                    break 'parse Ok(());
                }
            };
            if let Err(error) = result {
                state.fail(&port.shared, id, driver.region_token(), error);
            }
            selected.commit();
            Ok(())
        };
        if let Err(error) = parsed {
            let (_, _, state, _) = conn.parts();
            state.fail(
                &port.shared,
                id,
                driver.region_token(),
                crate::Error::Input(error),
            );
            close.request(close::Directive::with_policy(
                close::Reason::Protocol,
                close::Policy::Reconnect,
            ));
            return Ok(false);
        }
        conn.direct();
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let (source, _, state, _) = conn.parts();
        let bytes = source.as_ref();
        if !bytes.is_empty() {
            let error = match Length::try_new(bytes.len()) {
                Err(error) => error,
                Ok(actual) => {
                    let reason = match frame::Codec::required(self.codec.max_frame_bytes, bytes) {
                        Ok(required) => Reason::FrameTruncated {
                            actual,
                            required: Length::from_u32(required),
                        },
                        Err((reason, _)) => reason,
                    };
                    crate::Error::Protocol(reason)
                }
            };
            state.fail(&self.port.shared, id, driver.region_token(), error);
        }
        *conn.clear(&self.codec) = response::raw::Pending::default();
        Ok(true)
    }
}
