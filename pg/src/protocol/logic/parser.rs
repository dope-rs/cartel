use crate::{
    port::{
        Instance,
        config::HEADER_BYTES,
        replies::{self, Kind, Tag},
    },
    protocol::{
        Length, Reason, frame,
        logic::{
            Pending, Session, State, drain, payloads, sealed, startup,
            state::{Phase, Progress},
        },
        messages::Be,
    },
    reply::server,
};
use cartel_core::reply::{input::Target, order::Front};
use dope::core::driver::route::Identity;
use dope::{
    core::{
        driver::{self, route::KeyTag, schedule::app::Work},
        io::transfer::MAX_BYTES,
    },
    manifold::{
        app::receive,
        client::{
            Destination,
            close::{self, Request as _},
            conn,
            session::{
                self,
                response::{self, work},
            },
        },
        network::{conn::egress, wire},
    },
};
use o3::{
    base::cell::region,
    buffer::{self, resident, write::consume::scope},
};
use std::num::NonZero;

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> session::Parser<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn clear_send(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &State<'port, 'd, I, ID>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let Some((slot, _)) = self.port.shared.connection(id) else {
            return egress::Cleared::Done;
        };
        self.port.requests.lane(slot).clear(
            work,
            driver.region_token(),
            &self.port.shared.signals().egress,
        )
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &mut State<'port, 'd, I, ID>,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.port
            .shared
            .reconnect::<true>(id, crate::Error::Connection(reason));
    }

    type Observation = Self;
    type Codec = frame::Codec;
    type Pending = Pending<'d>;

    const DRIVER_ADMISSION: bool = true;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, KeyTag<ID>>,
        budget: &resident::Budget<'d, <KeyTag<ID> as Identity>::Path>,
        work: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let id = output.id();
        let port = self.port;
        let codec = &self.codec;
        let (source, _, state, pending) = conn.parts();
        let bytes = source.as_ref();
        let Some(header) = bytes.first_chunk() else {
            return conn.wait(Some(HEADER_BYTES));
        };
        let typ = header[0];
        let length = frame::Codec::length(codec.max_frame_bytes, header, bytes.len());
        let input = buffer::raw::Input::from(source);
        let mut selected = 'prefix: {
            let error = match length {
                Ok(count) => {
                    let size = NonZero::<usize>::MIN.saturating_add(count.get() as usize - 1);
                    match input.try_prefix(HEADER_BYTES, size) {
                        Ok(prefix) => break 'prefix prefix,
                        Err(scope::Error::Range(short)) => return conn.wait(Some(short.end())),
                        Err(error) => error,
                    }
                }
                Err((reason, discard)) => {
                    let count = NonZero::<usize>::MIN.saturating_add(discard - 1);
                    match input.try_prefix::<{ MAX_BYTES as u32 }>(0, count) {
                        Ok(prefix) => {
                            state.fail(
                                &port.shared,
                                id,
                                driver.region_token(),
                                crate::Error::Protocol(reason),
                            );
                            prefix.commit();
                            conn.direct();
                            return Ok(true);
                        }
                        Err(error) => error,
                    }
                }
            };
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
        };
        let result = match (typ, &state.phase) {
            (Be::ERROR, _) => state.server_error(
                port,
                id,
                driver,
                frame::Payload(selected.view()),
                pending,
                budget,
            ),
            (Be::NOTICE, _) => server::Fields::try_classify(sealed::wire(&selected))
                .map(drop)
                .map_err(crate::Error::Protocol),
            (_, Phase::Retiring(_) | Phase::Failed) => Ok(()),
            (Be::READY, Phase::Ready(entry)) => {
                let entry = *entry;
                match state.ready_status(
                    port,
                    id,
                    driver.region_token(),
                    sealed::wire(&selected),
                    entry,
                ) {
                    Err(error) => Err(error),
                    Ok(status) => {
                        selected.commit();
                        conn.direct();
                        let (_, _, state, pending) = conn.parts();
                        match drain::try_settle::<true, _, ID>(
                            port,
                            Some(entry),
                            state,
                            driver,
                            status,
                            work,
                        ) {
                            Ok(true) => {}
                            Ok(false) => Pending::ready(pending, status),
                            Err(error) => {
                                state.fail(&port.shared, id, driver.region_token(), error)
                            }
                        }
                        return Ok(true);
                    }
                }
            }
            (Be::NOTIFY, Phase::Ready(_)) => sealed::notification(
                sealed::wire(&selected),
                &budget.any(),
                &port.shared.notifications,
                driver.region_token(),
            ),
            (Be::PARAM_STATUS, Phase::Ready(_)) => payloads::parameter(sealed::wire(&selected)),
            (_, Phase::Ready(_)) if !matches!(state.progress, Progress::Running) => {
                Err(crate::Error::UnexpectedReadyMessage(typ))
            }
            (Be::DATA_ROW, Phase::Ready(entry)) => {
                let mut queue = replies::Lane::new(port, *entry, driver.region_token());
                let mut current = queue.ordered();
                match Tag::current(current.tag(), state.batch) {
                    Err(error) => Err(error),
                    Ok(None) => Err(crate::Error::Protocol(Reason::RowEmpty)),
                    Ok(Some(tag)) if matches!(tag.kind(), Kind::Sync(_)) => match current.front() {
                        Front::Detached => Ok(()),
                        Front::Open | Front::Denied => {
                            Err(crate::Error::Protocol(Reason::CommandData))
                        }
                        Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                    },
                    Ok(Some(_)) => match current.input() {
                        Ok(Target::Collected(target)) => sealed::collect(
                            target,
                            &mut selected,
                            codec,
                            budget,
                            port.retention_headroom,
                        ),
                        Ok(Target::Single(target)) => sealed::single(
                            target,
                            &selected,
                            pending,
                            budget,
                            port.retention_headroom,
                        ),
                        Ok(Target::Discard) | Err(Front::Detached) => Ok(()),
                        Err(Front::Denied) => Err(crate::Error::Protocol(Reason::CommandData)),
                        Err(Front::Empty) => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                        Err(Front::Open) => Err(crate::Error::ReplyFront(Front::Open)),
                    },
                }
            }
            (Be::COMMAND_DONE | Be::EMPTY_QUERY, Phase::Ready(entry)) => state.command(
                port,
                driver.region_token(),
                typ,
                sealed::wire(&selected),
                *entry,
            ),
            (Be::PARSE_DONE | Be::BIND_DONE | Be::NO_DATA | Be::SUSPENDED, Phase::Ready(_)) => {
                payloads::empty(typ, sealed::wire(&selected))
            }
            (_, Phase::Ready(_)) => Err(crate::Error::UnexpectedReadyMessage(typ)),
            _ => startup::control(
                state,
                port,
                id,
                output.queue(),
                driver.region_token(),
                typ,
                sealed::wire(&selected),
            ),
        };
        if let Err(error) = result {
            state.fail(&port.shared, id, driver.region_token(), error);
        }
        selected.commit();
        conn.direct();
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, KeyTag<ID>>,
        _: &resident::Budget<'d, <KeyTag<ID> as Identity>::Path>,
        _: &mut A,
        _: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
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
            state.fail(&self.port.shared, output.id(), driver.region_token(), error);
        }
        *conn.clear(&self.codec) = response::Pending::default();
        Ok(true)
    }
}
