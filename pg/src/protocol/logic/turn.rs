use crate::port::Instance;
use cartel_core::{
    frame::Sensitivity,
    reply::{
        input::Target,
        order::{self, Front},
        usage,
    },
};
use dope::{
    core::{driver, driver::route::KeyTag, io::transfer},
    manifold::{
        app::receive,
        client::{
            close, conn,
            session::{
                self, Input,
                response::{flow, work},
            },
        },
        network::{connection::egress, wire},
    },
};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident, write::consume::scope},
    depot::raw::Proof,
};

use crate::{
    port::{
        self,
        replies::{self, Kind, Tag},
        requests::{self, Body},
    },
    protocol::{
        Reason, Wire, encode, frame,
        logic::{Pending, Session, State, drain, payloads, state},
        messages,
        runtime::{ready::Entry, tx::poll},
        scram,
    },
    reply::{self, server},
    schema,
};

use std::num;

impl<'d, I: Instance, const ID: u8> port::Port<'d, I, ID> {
    pub(super) fn try_flush(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        sink: egress::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        input: Input,
    ) -> Result<(), crate::Error> {
        let region = driver.region_token();
        match &mut state.phase {
            state::Phase::Sasl { scram } => self.drive_scram(&sink, region, scram)?,
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => {
                let mut lane = replies::Lane::new(
                    self,
                    id,
                    Entry::from_source(unsafe { Proof::new((&self.shared, *entry)) }),
                    region,
                );
                let receiving = match input {
                    Input::Empty => false,
                    Input::Partial => lane.current(state.batch)?.is_none(),
                    Input::Yield | Input::Blocked => true,
                };
                lane.set_receiving(receiving);
                if matches!(state.phase, state::Phase::Ready(_))
                    && let Err(error) = lane.try_flush(self, &sink)
                {
                    self.shared.reconnect(id, error);
                }
            }
            state::Phase::Startup
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. }
            | state::Phase::Retiring(_)
            | state::Phase::Failed => {}
        }
        Ok(())
    }

    fn row_front(front: Front) -> Result<(), crate::Error> {
        match front {
            Front::Detached => Ok(()),
            Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
            Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
            Front::Open => Err(crate::Error::ReplyFront(front)),
        }
    }

    #[inline(never)]
    fn control_response(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        sink: egress::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        typ: u8,
        data: Wire<'_>,
    ) {
        let result = match typ {
            messages::Be::NOTICE_RESPONSE => match server::Fields::try_classify(data) {
                Ok(_) => Ok(()),
                Err(error) => Err(crate::Error::Protocol(error)),
            },
            _ => match state.phase {
                state::Phase::Startup | state::Phase::AwaitingReady | state::Phase::Sasl { .. } => {
                    self.startup(id, state, sink, driver, typ, data)
                }
                state::Phase::Preparing { remaining: None }
                    if typ == messages::Be::READY_FOR_QUERY =>
                {
                    self.prepared(id, state, driver.region_token(), data)
                }
                state::Phase::Preparing { ref mut remaining } => {
                    state::Prepare::receive(remaining, typ, data)
                }
                state::Phase::Ready(entry)
                | state::Phase::CopyInActive(entry)
                | state::Phase::CopyOutActive(entry) => self.ready(
                    id,
                    state,
                    driver.region_token(),
                    typ,
                    data,
                    Entry::from_source(unsafe { Proof::new((&self.shared, entry)) }),
                ),
                state::Phase::Retiring(_) | state::Phase::Failed => Ok(()),
            },
        };
        if let Err(error) = result {
            state.fail(&self.shared, id, driver.region_token(), error);
        }
    }

    #[inline(never)]
    fn server_error<'input, S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        driver: &mut driver::Local<'d>,
        data: frame::Payload<'input, S>,
        pending: &mut flow::Pending<Pending<'d>>,
        budget: &resident::Budget<'d>,
    ) -> Result<(), crate::Error> {
        let (plan, scope, disposition) = reply::Plan::parse(data)?;
        match state.phase {
            state::Phase::Startup
            | state::Phase::AwaitingReady
            | state::Phase::Sasl { .. }
            | state::Phase::Preparing { .. } => {
                let diagnostic = plan.try_build(budget)?;
                state.retire(
                    &self.shared,
                    id,
                    driver.region_token(),
                    &mut crate::Error::Closed,
                    disposition,
                );
                if disposition == port::Disposition::Permanent {
                    self.shared.signals.record_reply(diagnostic);
                }
                Ok(())
            }
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => self.reply_error(
                id,
                state,
                driver,
                plan,
                pending,
                budget,
                scope,
                Entry::from_source(unsafe { Proof::new((&self.shared, entry)) }),
            ),
            state::Phase::Retiring(_) | state::Phase::Failed => Ok(()),
        }
    }

    fn startup(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        sink: egress::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        typ: u8,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        use messages::Be;
        use payloads::AuthRequest;
        use state::Phase;

        let region = driver.region_token();
        let phase = &mut state.phase;
        match (typ, &mut *phase) {
            (Be::AUTH, Phase::Startup | Phase::Sasl { .. }) => {
                match (AuthRequest::decode(data)?, &mut *phase) {
                    (AuthRequest::Ok, phase) => {
                        if let Phase::Sasl { scram } = phase {
                            scram.finish()?;
                        }
                        *phase = Phase::AwaitingReady;
                    }
                    (AuthRequest::Sasl { mechanisms }, Phase::Startup) => {
                        let mode = mechanisms.pick()?;
                        let slot = self
                            .shared
                            .scram
                            .try_entry(id)
                            .map_err(crate::Error::ScramSlot)?;
                        let nonce = scram::Scram::nonce()?;
                        let mut frame = self.control(Sensitivity::Plain)?;
                        let mut out = encode::Writer(frame.spare());
                        let result = out.sasl_first(mode.as_str(), &nonce);
                        buffer::write::Commit::commit(out.0);
                        result?;
                        requests::try_insert(&sink, region, Body::Owned(frame).try_complete()?)?;
                        let scram = scram::Scram::new(slot, nonce);
                        *phase = Phase::Sasl { scram };
                    }
                    (AuthRequest::Other(method), Phase::Startup) => {
                        return Err(crate::Error::UnsupportedAuthMethod(method));
                    }
                    (
                        AuthRequest::SaslContinue { .. } | AuthRequest::SaslFinal { .. },
                        Phase::Startup,
                    ) => return Err(crate::Error::Auth(Reason::SaslContinue)),
                    (AuthRequest::SaslContinue { data }, Phase::Sasl { scram }) => {
                        scram.begin(self.shared.database.password().as_bytes(), data)?;
                        self.drive_scram(&sink, region, scram)?;
                    }
                    (AuthRequest::SaslFinal { data }, Phase::Sasl { scram }) => {
                        scram.verify_final(data)?
                    }
                    _ => return Err(crate::Error::Auth(Reason::SaslState)),
                }
            }
            (_, Phase::Sasl { .. }) => return Err(crate::Error::UnexpectedSaslMessage(typ)),
            (Be::PARAMETER_STATUS, Phase::AwaitingReady) => payloads::parameter(data)?,
            (Be::BACKEND_KEY_DATA, Phase::AwaitingReady) => self
                .shared
                .try_install_key(id, data)
                .map_err(crate::Error::Protocol)?,
            (Be::BACKEND_KEY_DATA, _) => {
                return Err(crate::Error::Protocol(Reason::BackendKeyBeforeAuth));
            }
            (Be::READY_FOR_QUERY, Phase::AwaitingReady)
                if matches!(payloads::ready_status(data)?, poll::Status::Idle) =>
            {
                let frame = Body::Borrowed(<I::Queries as schema::QuerySet>::PREPARE.wire())
                    .try_complete()?;
                requests::try_insert(&sink, region, frame)?;
                *phase = Phase::Preparing {
                    remaining: state::Prepare::first(),
                };
            }
            (Be::READY_FOR_QUERY, _) => return Err(crate::Error::Protocol(Reason::ReadyUnknown)),
            _ => return Err(crate::Error::UnexpectedStartupMessage(typ)),
        }
        Ok(())
    }

    fn drive_scram(
        &self,
        sink: &requests::Sink<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
        scram: &mut scram::Scram,
    ) -> Result<(), crate::Error> {
        let Some(derive) = scram.deriving() else {
            return Ok(());
        };
        // SAFETY: the native connection retains this same Port's admitted SCRAM slot.
        let Some(keys) = scram::Runtime::poll(
            unsafe { Proof::new((&self.shared.scram, scram.slot)) },
            derive.key(),
            self.shared.database.password().as_bytes(),
            region,
            &self.shared,
        ) else {
            return Ok(());
        };
        let mut frame = self.control(Sensitivity::Secret)?;
        let mut out = encode::Writer(frame.spare());
        let result = out.sasl_final(derive, keys);
        buffer::write::Commit::commit(out.0);
        let signature = result?;
        let frame = Body::Owned(frame).try_complete()?;
        scram.await_final(signature);
        requests::try_insert(sink, region, frame)
    }

    #[inline(always)]
    fn prepared(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        token: &mut region::Token<region::Identity<'d>>,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        if !matches!(payloads::ready_status(data)?, poll::Status::Idle) {
            return Err(crate::Error::Protocol(Reason::ReadyUnknown));
        }
        let Some(depth) = self.depth(id, token) else {
            return Err(crate::Error::Protocol(Reason::PrepareReplies));
        };
        if depth != order::Depth::ZERO {
            return Err(crate::Error::Protocol(Reason::PrepareRetained));
        }
        let entry = self.shared.try_ready(id).map_err(crate::Error::Protocol)?;
        state.phase = state::Phase::Ready(entry.index());
        Ok(())
    }
}

mod raw {
    use super::{
        Entry, Front, Instance, KeyTag, Kind, Pending, Proof, Reason, Session, Tag, Target, Wire,
        buffer, close, conn, drain, driver, egress, flow, frame, messages, num, payloads, port,
        receive, replies, resident, scope, session, state, transfer, usage, wire, work,
    };

    use close::Request as _;

    impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8>
        session::Parser<'w, 'd, W, KeyTag<ID>> for Session<'port, 'd, I, ID>
    where
        W: wire::Spec + 'd,
    {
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
            _: driver::schedule::ready::Target<'d>,
            sink: egress::Queue<'_, 'd, Self::Send>,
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
                        let entry =
                            Entry::from_source(unsafe { Proof::new((&port.shared, *entry)) });
                        let batch = state.batch;
                        let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
                        let current = queue.ordered();
                        let result = match Tag::current(current.tag(), batch) {
                            Err(error) => Err(error),
                            Ok(None) => Err(crate::Error::Protocol(Reason::RowEmpty)),
                            Ok(Some(tag)) if matches!(tag.kind(), Kind::Sync(_)) => {
                                match current.front() {
                                    Front::Detached => Ok(()),
                                    Front::Open | Front::Denied => {
                                        Err(crate::Error::Protocol(Reason::CommandData))
                                    }
                                    Front::Empty => {
                                        Err(crate::Error::Protocol(Reason::ReadyUnknown))
                                    }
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
                                        let tail = Wire::from_raw(unsafe {
                                            buffer::bytes::bounded::raw::Input::new(tail)
                                        });
                                        let (remaining, rows) = frame::Codec::following_rows(
                                            codec.max_frame_bytes,
                                            tail,
                                        );
                                        (bytes.len() - remaining, rows)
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
                                    let bytes = (end
                                        - rows.get() as usize * port::config::FRAME_HEADER_BYTES)
                                        as u32;
                                    let payload = selected.view();
                                    let result = match target
                                        .reserve(usage::Counted::new(bytes, rows))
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
                                            port::config::FRAME_HEADER_BYTES,
                                            num::NonZero::<usize>::MIN.saturating_add(len - 1),
                                        ) {
                                        Ok(selected) => selected,
                                        Err(error) => break 'parse Err(error),
                                    };
                                    let bytes = (len - port::config::FRAME_HEADER_BYTES) as u32;
                                    let payload = selected.view();
                                    let amount =
                                        usage::Counted::new(bytes, num::NonZero::<u32>::MIN);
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
                                                    unsafe { conn.direct().assume_blocked() };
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
                                Err(front) => port::Port::<I, ID>::row_front(front),
                            },
                        };
                        let selected = match input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                            port::config::FRAME_HEADER_BYTES,
                            num::NonZero::<usize>::MIN.saturating_add(len - 1),
                        ) {
                            Ok(selected) => selected,
                            Err(error) => break 'parse Err(error),
                        };
                        (selected, result)
                    }
                    (typ, phase) => {
                        let selected = match input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                            port::config::FRAME_HEADER_BYTES,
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
                                    Proof::new((&port.shared, *entry))
                                });
                                let status = port.ready_status(
                                    id,
                                    state,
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
                            (Be::ERROR_RESPONSE, _) => port.server_error(
                                id,
                                state,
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
                                port.control_response(
                                    id,
                                    state,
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
            _: driver::schedule::ready::Target<'d>,
            _: egress::Queue<'_, 'd, Self::Send>,
            driver: &mut driver::Local<'d>,
        ) -> Result<bool, receive::Failure> {
            if !conn.admit(work) {
                return Ok(false);
            }
            let (source, _, state, _) = conn.parts();
            let bytes = source.as_ref();
            if !bytes.is_empty() {
                let error = match crate::protocol::Length::try_new(bytes.len()) {
                    Err(error) => error,
                    Ok(actual) => {
                        let reason = match frame::Codec::required(self.codec.max_frame_bytes, bytes)
                        {
                            Ok(required) => Reason::FrameTruncated {
                                actual,
                                required: crate::protocol::Length::from_u32(required),
                            },
                            Err((reason, _)) => reason,
                        };
                        crate::Error::Protocol(reason)
                    }
                };
                state.fail(&self.port.shared, id, driver.region_token(), error);
            }
            *conn.clear(&self.codec) = flow::Pending::default();
            Ok(true)
        }

        fn resume<A: work::Admission>(
            &mut self,
            conn: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
            id: conn::Id<'d, KeyTag<ID>>,
            work: &mut A,
            _: &impl close::Request,
            _: driver::schedule::ready::Target<'d>,
            _: egress::Queue<'_, 'd, Self::Send>,
            driver: &mut driver::Local<'d>,
        ) {
            let (_, _, state, pending) = conn.parts();
            Pending::settle::<_, _, ID>(pending, self.port, work, id, state, driver);
        }
    }
}
