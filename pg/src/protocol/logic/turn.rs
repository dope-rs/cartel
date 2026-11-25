use crate::port::Instance;
use cartel_core::{frame::Sensitivity, reply::order};
use dope::manifold::client::session::{
    Input,
    response::{Delivery, Outcome as _},
};
use o3::{
    base::cell::region,
    depot::raw::Proof,
    buffer::{self, hold},
};

use crate::{
    port::{
        self, replies,
        requests::{self, Body},
    },
    protocol::{
        Reason, Wire, encode, frame,
        logic::{Context, Pending, payloads, state},
        messages,
        runtime::{ready::Entry, tx::poll},
        scram,
    },
    reply::{self, server},
    schema,
};

impl<'d, I: Instance, const ID: u8> port::Port<'d, I, ID> {
    pub(super) fn try_flush(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        input: Input,
    ) -> Result<(), crate::Error> {
        let parts = ctx.parts();
        let region = &mut parts.driver.into_regions().0;
        match &mut parts.state.phase {
            state::Phase::Sasl { scram } => self.drive_scram(&parts.sink, region, scram)?,
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => {
                let mut lane = replies::Lane::new(self, parts.conn_id, Entry::from_source(unsafe { Proof::new((&self.shared, *entry)) }), region);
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
            &mut parts.driver.into_regions().0,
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
            &mut parts.driver.into_regions().0,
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
    pub(super) fn receive<'id, 'input, R: buffer::Cursor + hold::raw::Retain<'d>>(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        frame: frame::Complete<'id, 'input, 'd, R>,
    ) -> frame::Item<'id, Delivery<Pending<'d>>>
    where
        'd: 'input,
    {
        use messages::Be;
        use state::Phase;

        let (result, end) = match (frame.tag(), &ctx.state.phase) {
            (Be::DATA_ROW, Phase::Ready(entry)) | (Be::COPY_DATA, Phase::CopyOutActive(entry))
                if matches!(ctx.state.progress, state::Progress::Running) =>
            {
                self.push(frame, Entry::from_source(unsafe { Proof::new((&self.shared, *entry)) }), ctx)?
            }
            (typ, phase) => {
                let (data, end) = frame.try_payload()?;
                let result = match (typ, phase) {
                    (Be::ERROR_RESPONSE, _) => self.server_error(ctx, data),
                    (
                        Be::NOTIFICATION_RESPONSE,
                        Phase::Ready(_) | Phase::CopyInActive(_) | Phase::CopyOutActive(_),
                    ) => payloads::notification(data, &self.shared.notifications, ctx.region())
                        .map(|()| None),
                    _ => {
                        let ready = self.control_response(ctx, typ, data.wire());
                        return Ok((Delivery::accept(ready.map(Pending::ready)), end));
                    }
                };
                (result, end)
            }
        };
        Ok((self.deliver(ctx, result), end))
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
                | state::Phase::CopyOutActive(entry) => self.ready(ctx, typ, data, Entry::from_source(unsafe { Proof::new((&self.shared, entry)) })),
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
            | state::Phase::CopyOutActive(entry) => self.reply_error(ctx, plan, scope, Entry::from_source(unsafe { Proof::new((&self.shared, entry)) })),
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
        let region = &mut parts.driver.into_regions().0;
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
                        let slot = self.shared.scram.try_entry(parts.conn_id)
                            .map_err(crate::Error::ScramSlot)?;
                        let nonce = scram::Scram::nonce()?;
                        let mut frame = self.control(Sensitivity::Plain)?;
                        let mut out = encode::Writer(frame.spare());
                        let result = out.sasl_first(mode.as_str(), &nonce);
                        out.0.commit();
                        result?;
                        requests::try_insert(
                            &parts.sink, region, Body::Owned(frame).try_complete()?,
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
            derive.key(), self.shared.database.password().as_bytes(), region, &self.shared,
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
