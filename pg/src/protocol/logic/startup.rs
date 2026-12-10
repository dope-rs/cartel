use crate::{
    port::{
        self, Instance, ready,
        requests::{self, Body, cancel::Key},
        sessions::peers::Status,
    },
    protocol::{
        Reason, Wire, encode,
        logic::{
            State, payloads,
            state::{self, Progress},
        },
        messages::Be,
        scram,
    },
    reply::server,
    schema,
};
use cartel_core::frame::Sensitivity;
use dope::{
    core::driver::route::KeyTag,
    manifold::{client::conn, network::conn::egress::metadata},
};
use o3::{base::cell::region, buffer::write::Commit};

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

pub(super) fn control<'p, 'd, I: Instance, const ID: u8>(
    state: &mut State<'p, 'd, I, ID>,
    port: &'p port::Port<'d, I, ID>,
    id: conn::Id<'d, KeyTag<ID>>,
    sink: metadata::Queue<'_, 'd, requests::Frame<'d>>,
    region: &mut region::Token<region::Identity<'d>>,
    typ: u8,
    data: Wire<'_>,
) -> Result<(), crate::Error> {
    use payloads::AuthRequest;
    use state::Phase;

    let phase = &mut state.phase;
    match (typ, &mut *phase) {
        (Be::NOTICE_RESPONSE, _) => {
            server::Fields::try_classify(data).map_err(crate::Error::Protocol)?;
        }
        (Be::READY_FOR_QUERY, Phase::Preparing { remaining: None }) => {
            if !matches!(payloads::ready_status(data)?, Status::Idle) {
                return Err(crate::Error::Protocol(Reason::ReadyUnknown));
            }
            let Some(entry) = ready::raw::Entry::lookup(&port.shared, id.index().into()) else {
                return Err(crate::Error::Protocol(Reason::PrepareReplies));
            };
            entry
                .try_ready(id, port.lane(id.lane()), region)
                .map_err(crate::Error::Protocol)?;
            *phase = Phase::Ready(entry);
        }
        (_, Phase::Preparing { remaining: rest }) => return Startup::receive(rest, typ, data),
        (_, Phase::Ready(entry)) => {
            let entry = *entry;
            return state.ready(port, id, region, typ, data, entry);
        }
        (_, Phase::Retiring(_) | Phase::Failed) => {}
        (Be::AUTH, Phase::Startup | Phase::Sasl { .. }) => {
            match (AuthRequest::decode(data)?, &mut *phase) {
                (AuthRequest::Ok, phase) => {
                    if let Phase::Sasl { scram } = phase {
                        scram.finish()?;
                    }
                    *phase = Phase::AwaitingReady;
                }
                (AuthRequest::Sasl { mechanisms: set }, Phase::Startup) => {
                    set.select()?;
                    let slot = port
                        .shared
                        .scram
                        .try_entry(id)
                        .map_err(crate::Error::ScramSlot)?;
                    let nonce = scram::Scram::nonce()?;
                    let mut frame = port.requests.control(Sensitivity::Plain)?;
                    let mut out = encode::Writer::new(frame.spare());
                    let result = scram::Scram::write_first(&mut out, &nonce);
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
