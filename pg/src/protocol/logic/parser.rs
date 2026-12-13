use crate::{
    port::{
        Instance,
        replies::{self, Kind, Tag},
    },
    protocol::{
        Length, Reason, frame,
        logic::{Pending, Session, State, drain, sealed, startup, state},
        messages,
    },
};
use cartel_core::reply::{input::Target, order::Front};
use dope::core::driver::route::Identity;
use dope::{
    core::driver::{self, route::KeyTag, schedule::app::Work},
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
use o3::{base::cell::region, buffer::resident};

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
        'parse: {
            use messages::Be;
            use state::Phase;

            let (source, _, state, pending) = conn.parts();
            let (typ, selected) = match sealed::read(codec, source) {
                Ok(sealed::Read::Frame(tag, selected)) => (tag, selected),
                Ok(sealed::Read::Wait(count)) => return conn.wait(Some(count)),
                Ok(sealed::Read::Discard(reason, selected)) => {
                    state.fail(
                        &port.shared,
                        id,
                        driver.region_token(),
                        crate::Error::Protocol(reason),
                    );
                    selected.commit();
                    break 'parse;
                }
                Err(error) => {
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
            };
            let (selected, result) = match (typ, &state.phase) {
                (Be::DATA_ROW, Phase::Ready(entry))
                    if matches!(state.progress, state::Progress::Running) =>
                'row: {
                    let entry = *entry;
                    let batch = state.batch;
                    let mut queue = replies::Lane::new(port, entry, driver.region_token());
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
                                break 'row sealed::collect(
                                    target,
                                    selected,
                                    codec,
                                    budget,
                                    port.retention_headroom,
                                );
                            }
                            Ok(Target::Single(target)) => sealed::single(
                                target,
                                &selected,
                                pending,
                                budget,
                                port.retention_headroom,
                            ),
                            Ok(Target::Discard) => Ok(()),
                            Err(front) => match front {
                                Front::Detached => Ok(()),
                                Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
                                Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                                Front::Open => Err(crate::Error::ReplyFront(front)),
                            },
                        },
                    };
                    (selected, result)
                }
                (tag, Phase::Retiring(_) | Phase::Failed)
                    if !matches!(tag, Be::ERROR | Be::NOTICE) =>
                {
                    selected.commit();
                    break 'parse;
                }
                (typ, phase) => {
                    let payload = frame::Payload(selected.view());
                    let result = match (typ, phase) {
                        (Be::READY, Phase::Ready(entry)) => {
                            let entry = *entry;
                            let status = match state.ready_status(
                                port,
                                id,
                                driver.region_token(),
                                crate::protocol::Wire::from(&payload),
                                entry,
                            ) {
                                Ok(status) => status,
                                Err(error) => {
                                    state.fail(&port.shared, id, driver.region_token(), error);
                                    selected.commit();
                                    break 'parse;
                                }
                            };
                            selected.commit();
                            conn.direct();
                            let (_, _, state, pending) = conn.parts();
                            let ready = Some(entry);
                            match drain::try_settle::<true, _, ID>(
                                port, ready, state, driver, status, work,
                            ) {
                                Ok(true) => {}
                                Ok(false) => Pending::ready(pending, status),
                                Err(error) => {
                                    state.fail(&port.shared, id, driver.region_token(), error)
                                }
                            }
                            return Ok(true);
                        }
                        (Be::ERROR, _) => {
                            state.server_error(port, id, driver, payload, pending, budget)
                        }
                        (Be::NOTIFY, Phase::Ready(_)) => sealed::notification(
                            crate::protocol::Wire::from(&payload),
                            &budget.any(),
                            &port.shared.notifications,
                            driver.region_token(),
                        ),
                        _ => startup::control(
                            state,
                            port,
                            id,
                            output.queue(),
                            driver.region_token(),
                            typ,
                            crate::protocol::Wire::from(&payload),
                        ),
                    };
                    (selected, result)
                }
            };
            if let Err(error) = result {
                state.fail(&port.shared, id, driver.region_token(), error);
            }
            selected.commit();
        }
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
