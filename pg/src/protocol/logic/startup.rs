use crate::{
    port::{
        self, Instance,
        ready::entries::Entry,
        requests::{self, Body, cancel::Key},
        sessions::peers::Status,
    },
    protocol::{
        Reason, Wire, encode, frame,
        logic::{
            self, State, payloads,
            state::{self, Progress},
        },
        messages::{self, Be},
        scram,
    },
    reply::{self, server},
    schema,
};
use cartel_core::{frame::Sensitivity, reply::order};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::{
        client::{conn, session::response},
        network::conn::egress::metadata,
    },
};
use o3::{
    base::cell::region,
    buffer::{hold, resident, write::Commit},
    depot,
};

enum Expect {
    Parse,
    Parameters,
    Description,
}

pub(super) struct Startup<I> {
    cursor: schema::Cursor<I>,
    expect: Expect,
}

impl<I: schema::QuerySet> Startup<I> {
    pub(super) fn first() -> Option<Self> {
        schema::Cursor::first().map(|cursor| Self {
            cursor,
            expect: Expect::Parse,
        })
    }

    pub(super) fn receive(
        rest: &mut Option<Self>,
        typ: u8,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        let prepare = match (typ, rest.as_mut()) {
            (Be::PARAMETER_STATUS, _) => return payloads::parameter(data),
            (Be::READY_FOR_QUERY, _) => {
                return Err(crate::Error::Protocol(Reason::ReadyBeforeDescription));
            }
            (_, Some(prepare)) => prepare,
            (_, None) => return Err(crate::Error::UnexpectedEagerPrepareMessage(typ)),
        };
        prepare.expect = match (&prepare.expect, typ) {
            (Expect::Parse, Be::PARSE_COMPLETE) => {
                payloads::empty(typ, data)?;
                Expect::Parameters
            }
            (Expect::Parameters, Be::PARAMETER_DESCRIPTION) => {
                prepare.cursor.parameters(data.as_slice())?;
                Expect::Description
            }
            (Expect::Description, Be::ROW_DESCRIPTION | Be::NO_DATA) => {
                if !prepare
                    .cursor
                    .advance(data.as_slice(), typ == Be::ROW_DESCRIPTION)?
                {
                    *rest = None;
                    return Ok(());
                }
                Expect::Parse
            }
            (_, other) => return Err(crate::Error::UnexpectedEagerPrepareMessage(other)),
        };
        Ok(())
    }
}

const _: () = assert!(std::mem::size_of::<Progress>() == std::mem::size_of::<bool>());
const _: () = assert!(std::mem::align_of::<Progress>() == std::mem::align_of::<bool>());

pub(super) fn control<'d, I: Instance, const ID: u8>(
    state: &mut State<I>,
    port: &port::Port<'d, I, ID>,
    id: conn::Id<'d, KeyTag<ID>>,
    sink: metadata::Queue<'_, 'd, requests::Frame<'d>>,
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
                startup(state, port, id, sink, driver, typ, data)
            }
            state::Phase::Preparing { remaining: None } if typ == messages::Be::READY_FOR_QUERY => {
                prepared(state, port, id, driver.region_token(), data)
            }
            state::Phase::Preparing {
                remaining: ref mut rest,
            } => Startup::receive(rest, typ, data),
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => state.ready(
                port,
                id,
                driver.region_token(),
                typ,
                data,
                Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, entry)) }),
            ),
            state::Phase::Retiring(_) | state::Phase::Failed => Ok(()),
        },
    };
    if let Err(error) = result {
        state.fail(&port.shared, id, driver.region_token(), error);
    }
}

pub(super) fn server_error<
    'd,
    'input,
    I: Instance,
    S: hold::raw::Retain<'d> + ?Sized,
    const ID: u8,
>(
    state: &mut State<I>,
    port: &port::Port<'d, I, ID>,
    id: conn::Id<'d, KeyTag<ID>>,
    driver: &mut driver::Local<'d>,
    data: frame::Payload<'input, S>,
    pending: &mut response::raw::Pending<logic::Pending<'d>>,
    budget: &resident::Budget<'d>,
) -> Result<(), crate::Error> {
    let (plan, scope, fate) = reply::Plan::parse(data)?;
    match state.phase {
        state::Phase::Startup
        | state::Phase::AwaitingReady
        | state::Phase::Sasl { .. }
        | state::Phase::Preparing { .. } => {
            let report = plan.try_build(budget)?;
            state.retire(
                &port.shared,
                id,
                driver.region_token(),
                &mut crate::Error::Closed,
                fate,
            );
            if fate == port::Disposition::Permanent {
                port.shared.signals.record_reply(report);
            }
            Ok(())
        }
        state::Phase::Ready(entry)
        | state::Phase::CopyInActive(entry)
        | state::Phase::CopyOutActive(entry) => state.reply_error(
            port,
            id,
            driver,
            plan,
            pending,
            budget,
            scope,
            Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, entry)) }),
        ),
        state::Phase::Retiring(_) | state::Phase::Failed => Ok(()),
    }
}

fn startup<'d, I: Instance, const ID: u8>(
    state: &mut State<I>,
    port: &port::Port<'d, I, ID>,
    id: conn::Id<'d, KeyTag<ID>>,
    sink: metadata::Queue<'_, 'd, requests::Frame<'d>>,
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
                (AuthRequest::Sasl { mechanisms: set }, Phase::Startup) => {
                    let mode = set.pick()?;
                    let slot = port
                        .shared
                        .scram
                        .try_entry(id)
                        .map_err(crate::Error::ScramSlot)?;
                    let nonce = scram::Scram::nonce()?;
                    let mut frame = port.requests.control(Sensitivity::Plain)?;
                    let mut out = encode::Writer(frame.spare());
                    let result = out.sasl_first(mode.as_str(), &nonce);
                    Commit::commit(out.0);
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
                    scram.begin(port.shared.database.password().as_bytes(), data)?;
                    port.drive_scram(&sink, region, scram)?;
                }
                (AuthRequest::SaslFinal { data }, Phase::Sasl { scram }) => {
                    scram.verify_final(data)?
                }
                _ => return Err(crate::Error::Auth(Reason::SaslState)),
            }
        }
        (_, Phase::Sasl { .. }) => return Err(crate::Error::UnexpectedSaslMessage(typ)),
        (Be::PARAMETER_STATUS, Phase::AwaitingReady) => payloads::parameter(data)?,
        (Be::BACKEND_KEY_DATA, Phase::AwaitingReady) => {
            Key::try_install(&port.shared, id, data).map_err(crate::Error::Protocol)?
        }
        (Be::BACKEND_KEY_DATA, _) => {
            return Err(crate::Error::Protocol(Reason::BackendKeyBeforeAuth));
        }
        (Be::READY_FOR_QUERY, Phase::AwaitingReady)
            if matches!(payloads::ready_status(data)?, Status::Idle) =>
        {
            let frame =
                Body::Borrowed(<I::Queries as schema::QuerySet>::PREPARE.wire()).try_complete()?;
            requests::try_insert(&sink, region, frame)?;
            *phase = Phase::Preparing {
                remaining: Startup::first(),
            };
        }
        (Be::READY_FOR_QUERY, _) => return Err(crate::Error::Protocol(Reason::ReadyUnknown)),
        _ => return Err(crate::Error::UnexpectedStartupMessage(typ)),
    }
    Ok(())
}

fn prepared<'d, I: Instance, const ID: u8>(
    state: &mut State<I>,
    port: &port::Port<'d, I, ID>,
    id: conn::Id<'d, KeyTag<ID>>,
    token: &mut region::Token<region::Identity<'d>>,
    data: Wire<'_>,
) -> Result<(), crate::Error> {
    if !matches!(payloads::ready_status(data)?, Status::Idle) {
        return Err(crate::Error::Protocol(Reason::ReadyUnknown));
    }
    let Some(depth) = port.depth(id, token) else {
        return Err(crate::Error::Protocol(Reason::PrepareReplies));
    };
    if depth != order::Depth::ZERO {
        return Err(crate::Error::Protocol(Reason::PrepareRetained));
    }
    let entry = port.shared.try_ready(id).map_err(crate::Error::Protocol)?;
    state.phase = state::Phase::Ready(entry.index());
    Ok(())
}
