use crate::{
    port::{
        self, Instance,
        ready::queue::Entry,
        requests::{self, cancel},
        sessions::peers::Status,
    },
    protocol::{
        Reason, Wire, encode,
        logic::{
            State, payloads,
            state::{self, Progress},
        },
        messages::Be,
        scram::Scram,
    },
    reply::server,
    schema,
};
use cartel_core::frame::Sensitivity;
use dope::{
    core::driver::route::KeyTag,
    manifold::{
        client::conn,
        network::conn::egress::{NonEmpty, metadata},
    },
};
use o3::{
    base::cell::region,
    buffer::write::{Commit, SpareExt as _},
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
            (Be::PARAM_STATUS, _) => return payloads::parameter(data),
            (Be::READY, _) => {
                return Err(crate::Error::Protocol(Reason::ReadyBeforeDescription));
            }
            (_, Some(prepare)) => prepare,
            (_, None) => return Err(crate::Error::UnexpectedEagerPrepareMessage(typ)),
        };
        prepare.expect = match (&prepare.expect, typ) {
            (Expect::Parse, Be::PARSE_DONE) => {
                payloads::empty(typ, data)?;
                Expect::Parameters
            }
            (Expect::Parameters, Be::PARAM_DESC) => {
                prepare.cursor.parameters(data.as_slice())?;
                Expect::Description
            }
            (Expect::Description, Be::ROW_DESC | Be::NO_DATA) => {
                if !prepare
                    .cursor
                    .advance(data.as_slice(), typ == Be::ROW_DESC)?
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
    sink: metadata::Queue<'_, 'd, crate::RequestFrame<'d>>,
    region: &mut region::Token<region::Identity<'d>>,
    typ: u8,
    data: Wire<'_>,
) -> Result<(), crate::Error> {
    use payloads::AuthRequest;
    use state::Phase;

    let phase = &mut state.phase;
    match (typ, &mut *phase) {
        (Be::NOTICE, _) => {
            server::Fields::try_classify(data).map_err(crate::Error::Protocol)?;
        }
        (Be::READY, Phase::Preparing { remaining: None }) => {
            if !matches!(payloads::ready_status(data)?, Status::Idle) {
                return Err(crate::Error::Protocol(Reason::ReadyUnknown));
            }
            let entry = Entry::lookup(&port.shared, id.index().into())
                .ok_or(crate::Error::Protocol(Reason::PrepareReplies))?;
            entry
                .try_ready(id, &port.responses, region)
                .map_err(crate::Error::Protocol)?;
            *phase = Phase::Ready(entry);
        }
        (_, Phase::Preparing { remaining: rest }) => return Startup::receive(rest, typ, data),
        (_, Phase::Ready(entry)) => {
            let entry = *entry;
            return state.ready(port, region, typ, data, entry);
        }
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
                    let slots = &port.shared.scram;
                    let grant = slots.try_entry(id).map_err(crate::Error::ScramSlot)?;
                    let nonce = Scram::<ID>::nonce()?;
                    let mut frame = port.requests.control(Sensitivity::Plain)?;
                    let mut out = encode::Writer::new(frame.item_mut().spare());
                    Scram::<ID>::write_first(&mut out, &nonce)?;
                    Commit::commit(out.0);
                    let message = NonEmpty::try_new(crate::RequestFrame::Owned(frame))?;
                    requests::try_insert(&sink, region, message)?;
                    let scram = Scram::new(grant.publish(), nonce);
                    *phase = Phase::Sasl { scram };
                }
                (AuthRequest::Other(method), Phase::Startup) => {
                    return Err(crate::Error::UnsupportedAuthMethod(method));
                }
                (_, Phase::Startup) => return Err(crate::Error::Auth(Reason::SaslContinue)),
                (AuthRequest::SaslContinue { data }, Phase::Sasl { scram }) => {
                    scram.begin(port.shared.database.password().as_bytes(), data)?;
                    port::Scram::drive(port, &sink, region, scram)?;
                }
                (AuthRequest::SaslFinal { data }, Phase::Sasl { scram }) => {
                    scram.verify_final(data)?
                }
                _ => return Err(crate::Error::Auth(Reason::SaslState)),
            }
        }
        (_, Phase::Sasl { .. }) => return Err(crate::Error::UnexpectedSaslMessage(typ)),
        (Be::PARAM_STATUS, Phase::AwaitingReady) => payloads::parameter(data)?,
        (Be::BACKEND_KEY, Phase::AwaitingReady) => {
            cancel::Bound::try_install(&port.shared, id, data).map_err(crate::Error::Protocol)?
        }
        (Be::BACKEND_KEY, _) => {
            return Err(crate::Error::Protocol(Reason::BackendKeyBeforeAuth));
        }
        (Be::READY, Phase::AwaitingReady)
            if matches!(payloads::ready_status(data)?, Status::Idle) =>
        {
            let prepare = <I::Queries as schema::QuerySet>::PREPARE.wire();
            let frame = NonEmpty::try_new(crate::RequestFrame::Borrowed(prepare))?;
            requests::try_insert(&sink, region, frame)?;
            *phase = Phase::Preparing {
                remaining: Startup::first(),
            };
        }
        (Be::READY, _) => return Err(crate::Error::Protocol(Reason::ReadyUnknown)),
        _ => return Err(crate::Error::UnexpectedStartupMessage(typ)),
    }
    Ok(())
}
