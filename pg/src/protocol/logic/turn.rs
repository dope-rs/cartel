use crate::port::Instance;
use cartel_core::{
    frame::Sensitivity,
    reply::{
        input::Target,
        order::{self, Front},
        usage,
    },
};
use dope::core::io::transfer;
use dope::manifold::client::session::{
    Input, codec,
    response::{Delivery, Outcome as _},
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
        logic::{self, Context, Pending, payloads, state},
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
        ctx: &mut Context<'_, 'd, I, ID>,
        input: Input,
    ) -> Result<(), crate::Error> {
        let parts = ctx.parts();
        let region = parts.driver.region_token();
        match &mut parts.state.phase {
            state::Phase::Sasl { scram } => self.drive_scram(&parts.sink, region, scram)?,
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => {
                let mut lane = replies::Lane::new(
                    self,
                    parts.conn_id,
                    Entry::from_source(unsafe { Proof::new((&self.shared, *entry)) }),
                    region,
                );
                let receiving = match input {
                    Input::Empty => false,
                    Input::Partial => lane.current(parts.state.batch)?.is_none(),
                    Input::Yield | Input::Blocked => true,
                };
                lane.set_receiving(receiving);
                if matches!(parts.state.phase, state::Phase::Ready(_))
                    && let Err(error) = lane.try_flush(self, &parts.sink)
                {
                    self.shared.reconnect(parts.conn_id, error);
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

    pub(super) fn fail(&self, ctx: &mut Context<'_, 'd, I, ID>, error: crate::Error) {
        let parts = ctx.parts();
        parts.state.fail(
            &self.shared,
            parts.conn_id,
            parts.driver.region_token(),
            error,
        );
    }

    pub(super) fn server_closed(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        disposition: port::Disposition,
    ) {
        let parts = ctx.parts();
        parts.state.retire(
            &self.shared,
            parts.conn_id,
            parts.driver.region_token(),
            &mut crate::Error::Closed,
            disposition,
        );
    }

    pub(super) fn deliver(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        result: Result<Option<Pending<'d>>, crate::Error>,
    ) -> Delivery<Pending<'d>> {
        Delivery::accept(self.settle(ctx, result))
    }

    fn settle<T>(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        result: Result<Option<T>, crate::Error>,
    ) -> Option<T> {
        match result {
            Ok(next) => next,
            Err(error) => {
                self.fail(ctx, error);
                None
            }
        }
    }

    #[inline(always)]
    pub(super) fn receive<R>(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        codec: &frame::Codec,
        storage: &mut R,
        budget: &resident::Budget<'d>,
        limit: codec::staging::Limit,
    ) -> Result<codec::Step<Delivery<Pending<'d>>>, scope::Error>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        use messages::Be;
        use state::Phase;

        let bytes = storage.as_ref();
        let len = match frame::Codec::required(codec.max_frame_bytes, bytes) {
            Ok(len) => len as usize,
            Err((reason, discard)) => {
                let selected = buffer::Input::from(storage)
                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                        0,
                        num::NonZero::<usize>::MIN.saturating_add(discard - 1),
                    )?;
                let delivery = self.deliver(ctx, Err(crate::Error::Protocol(reason)));
                return Ok(codec::Step::item(selected, delivery));
            }
        };
        if len > bytes.len() {
            return Ok(codec::Step::wait(storage, limit, Some(len)));
        }
        // SAFETY: required is at least five; the complete input contains this tag.
        let typ = unsafe { *bytes.get_unchecked(0) };
        let input = buffer::Input::from(storage);
        match (typ, &ctx.state.phase) {
            (Be::DATA_ROW, Phase::Ready(entry)) | (Be::COPY_DATA, Phase::CopyOutActive(entry))
                if matches!(ctx.state.progress, state::Progress::Running) =>
            {
                let entry = Entry::from_source(unsafe { Proof::new((&self.shared, *entry)) });
                let batch = ctx.state.batch;
                let mut queue = replies::Lane::new(self, ctx.conn_id, entry, ctx.region());
                let current = queue.ordered();
                let result = match Tag::current(current.tag(), batch) {
                    Err(error) => Err(error),
                    Ok(None) => Err(crate::Error::Protocol(Reason::RowEmpty)),
                    Ok(Some(tag)) if matches!(tag.kind(), Kind::Sync(_)) => match current.front() {
                        Front::Detached => Ok(None),
                        Front::Open | Front::Denied => {
                            Err(crate::Error::Protocol(Reason::CommandData))
                        }
                        Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                    },
                    Ok(Some(_)) => match current.input() {
                        Ok(Target::Collected(target)) => {
                            let (end, rows) = if typ == Be::DATA_ROW {
                                let bytes = input.as_slice();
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
                                let (remaining, rows) =
                                    frame::Codec::following_rows(codec.max_frame_bytes, tail);
                                (bytes.len() - remaining, rows)
                            } else {
                                (len, num::NonZero::<u32>::MIN)
                            };
                            let selected = input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                0,
                                num::NonZero::<usize>::MIN.saturating_add(end - 1),
                            )?;
                            let result = Self::row_result::<_, _, true>(target.try_build(
                                replies::Run::new(
                                    frame::Payload(selected.defer(budget)),
                                    rows,
                                    self.retention_headroom,
                                ),
                            ));
                            return Ok(codec::Step::item(selected, self.deliver(ctx, result)));
                        }
                        Ok(Target::Single(target)) => {
                            let selected = input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                port::config::FRAME_HEADER_BYTES,
                                num::NonZero::<usize>::MIN.saturating_add(len - 1),
                            )?;
                            let result = Self::row_result::<_, _, false>(target.try_build(
                                replies::RowPlan::row(
                                    frame::Payload(selected.defer(budget)),
                                    self.retention_headroom,
                                ),
                            ));
                            return Ok(codec::Step::item(selected, self.deliver(ctx, result)));
                        }
                        Ok(Target::Discard) => Ok(None),
                        Err(front) => Self::row_front(front),
                    },
                };
                let selected = input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                    port::config::FRAME_HEADER_BYTES,
                    num::NonZero::<usize>::MIN.saturating_add(len - 1),
                )?;
                Ok(codec::Step::item(selected, self.deliver(ctx, result)))
            }
            (typ, phase) => {
                let selected = input.try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                    port::config::FRAME_HEADER_BYTES,
                    num::NonZero::<usize>::MIN.saturating_add(len - 1),
                )?;
                let delivery = {
                    let data = frame::Payload(selected.defer(budget));
                    match (typ, phase) {
                        (Be::ERROR_RESPONSE, _) => {
                            let result = self.server_error(ctx, data);
                            self.deliver(ctx, result)
                        }
                        (
                            Be::NOTIFICATION_RESPONSE,
                            Phase::Ready(_) | Phase::CopyInActive(_) | Phase::CopyOutActive(_),
                        ) => {
                            let result = payloads::notification(
                                data,
                                &self.shared.notifications,
                                ctx.region(),
                            )
                            .map(|()| None);
                            self.deliver(ctx, result)
                        }
                        _ => {
                            let ready = self.control_response(ctx, typ, data.wire());
                            Delivery::accept(ready.map(Pending::ready))
                        }
                    }
                };
                Ok(codec::Step::item(selected, delivery))
            }
        }
    }

    fn row_front(front: Front) -> Result<Option<logic::Pending<'d>>, crate::Error> {
        match front {
            Front::Detached => Ok(None),
            Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
            Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
            Front::Open => Err(crate::Error::ReplyFront(front)),
        }
    }

    fn row_result<B, V, const COLLECTED: bool>(
        result: Result<(), usage::PushError<B, (B, hold::Error), V>>,
    ) -> Result<Option<logic::Pending<'d>>, crate::Error>
    where
        B: usage::Build<V, Error = (B, hold::Error)>,
        V: usage::Footprint + Into<crate::port::replies::Row<'d>>,
    {
        match result {
            Ok(()) => Ok(None),
            Err(usage::PushError::Backpressure { builder, cause }) => {
                if COLLECTED {
                    Err(crate::Error::ReplyCapacity(usage::Capacity::Unavailable(
                        cause,
                    )))
                } else {
                    <B as usage::Build<V>>::try_build(builder)
                        .map(|row| Some(logic::Pending::reply(Ok(row.into()))))
                        .map_err(|(_, error)| crate::Error::ResponseRetention(error))
                }
            }
            Err(usage::PushError::Capacity { cause, .. }) => {
                Err(crate::Error::ReplyCapacity(cause))
            }
            Err(usage::PushError::Front { front, .. }) => Self::row_front(front),
            Err(usage::PushError::Build((_, error))) => Err(crate::Error::ResponseRetention(error)),
            Err(usage::PushError::Footprint {
                declared: plan,
                actual,
                ..
            }) => Err(crate::Error::ReplyFootprint {
                declared: plan,
                actual,
            }),
        }
    }

    #[inline(never)]
    fn control_response(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        typ: u8,
        data: Wire<'_>,
    ) -> Option<poll::Status> {
        let result = match typ {
            messages::Be::NOTICE_RESPONSE => server::Fields::try_classify(data)
                .map(|_| None)
                .map_err(crate::Error::Protocol),
            _ => match ctx.state.phase {
                state::Phase::Startup | state::Phase::AwaitingReady | state::Phase::Sasl { .. } => {
                    self.startup(ctx, typ, data).map(|()| None)
                }
                state::Phase::Preparing { remaining: None }
                    if typ == messages::Be::READY_FOR_QUERY =>
                {
                    self.prepared(ctx, data).map(|()| None)
                }
                state::Phase::Preparing { ref mut remaining } => {
                    state::Prepare::receive(remaining, typ, data).map(|()| None)
                }
                state::Phase::Ready(entry)
                | state::Phase::CopyInActive(entry)
                | state::Phase::CopyOutActive(entry) => self.ready(
                    ctx,
                    typ,
                    data,
                    Entry::from_source(unsafe { Proof::new((&self.shared, entry)) }),
                ),
                state::Phase::Retiring(_) | state::Phase::Failed => Ok(None),
            },
        };
        self.settle(ctx, result)
    }

    #[inline(never)]
    fn server_error<'input, R: buffer::Cursor + hold::raw::Retain<'d>>(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        data: frame::Payload<'input, 'd, R>,
    ) -> Result<Option<Pending<'d>>, crate::Error>
    where
        'd: 'input,
    {
        let (plan, scope, disposition) = reply::Plan::parse(data)?;
        match ctx.state.phase {
            state::Phase::Startup
            | state::Phase::AwaitingReady
            | state::Phase::Sasl { .. }
            | state::Phase::Preparing { .. } => {
                let diagnostic = plan.try_build()?;
                self.server_closed(ctx, disposition);
                if disposition == port::Disposition::Permanent {
                    self.shared.signals.record_reply(diagnostic);
                }
                Ok(None)
            }
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => self.reply_error(
                ctx,
                plan,
                scope,
                Entry::from_source(unsafe { Proof::new((&self.shared, entry)) }),
            ),
            state::Phase::Retiring(_) | state::Phase::Failed => Ok(None),
        }
    }

    fn startup(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        typ: u8,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        use messages::Be;
        use payloads::AuthRequest;
        use state::Phase;

        let parts = ctx.parts();
        let region = parts.driver.region_token();
        let phase = &mut parts.state.phase;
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
                            .try_entry(parts.conn_id)
                            .map_err(crate::Error::ScramSlot)?;
                        let nonce = scram::Scram::nonce()?;
                        let mut frame = self.control(Sensitivity::Plain)?;
                        let mut out = encode::Writer(frame.spare());
                        let result = out.sasl_first(mode.as_str(), &nonce);
                        out.0.commit();
                        result?;
                        requests::try_insert(
                            &parts.sink,
                            region,
                            Body::Owned(frame).try_complete()?,
                        )?;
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
                        self.drive_scram(&parts.sink, region, scram)?;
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
                .try_install_key(parts.conn_id, data)
                .map_err(crate::Error::Protocol)?,
            (Be::BACKEND_KEY_DATA, _) => {
                return Err(crate::Error::Protocol(Reason::BackendKeyBeforeAuth));
            }
            (Be::READY_FOR_QUERY, Phase::AwaitingReady)
                if matches!(payloads::ready_status(data)?, poll::Status::Idle) =>
            {
                let frame = Body::Borrowed(<I::Queries as schema::QuerySet>::PREPARE.wire())
                    .try_complete()?;
                requests::try_insert(&parts.sink, region, frame)?;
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
        out.0.commit();
        let signature = result?;
        let frame = Body::Owned(frame).try_complete()?;
        scram.await_final(signature);
        requests::try_insert(sink, region, frame)
    }

    #[inline(always)]
    fn prepared(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        if !matches!(payloads::ready_status(data)?, poll::Status::Idle) {
            return Err(crate::Error::Protocol(Reason::ReadyUnknown));
        }
        let Some(depth) = self.depth(ctx.conn_id, ctx.region()) else {
            return Err(crate::Error::Protocol(Reason::PrepareReplies));
        };
        if depth != order::Depth::ZERO {
            return Err(crate::Error::Protocol(Reason::PrepareRetained));
        }
        let entry = self
            .shared
            .try_ready(ctx.conn_id)
            .map_err(crate::Error::Protocol)?;
        ctx.state.phase = state::Phase::Ready(entry.index());
        Ok(())
    }
}
