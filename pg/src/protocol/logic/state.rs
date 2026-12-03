use crate::port::Shared;
use crate::port::{Entry, Key, poll};
use crate::{
    port::{
        self, Disposition, Instance, access,
        replies::{self, Kind, Tag},
        requests::{self, Body},
    },
    protocol::{
        Reason, Wire, encode, frame,
        logic::{self, payloads, state},
        messages::{self, Be},
        scram,
    },
    reply::{self, server},
    schema,
};
use cartel_core::{
    frame::Sensitivity,
    reply::order::{self, Front},
};
use dope::{
    core::{driver, driver::route::KeyTag},
    manifold::{
        client::{
            conn,
            session::{Input, response::flow},
        },
        network::connection::egress,
    },
};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident, write::Commit},
    depot::{self, queue::links},
};

pub struct State<I: Instance> {
    pub(super) phase: Phase<I>,
    pub(super) progress: Progress,
    pub(super) batch: replies::Batch,
}

impl<I: Instance> Default for State<I> {
    fn default() -> Self {
        Self {
            phase: Phase::Startup,
            progress: Progress::Running,
            batch: replies::Batch::default(),
        }
    }
}

#[derive(Clone, Copy, Default)]
#[repr(u8)]
pub(super) enum Progress {
    #[default]
    Running,
    Complete,
    Missing,
    Skipping,
    /// ReadyForQuery can resolve this unclassified diagnostic against the ordered command.
    /// Connection loss cannot establish its scope.
    Unknown,
}

enum Expect {
    Parse,
    Parameters,
    Description,
}

pub(super) struct Prepare<I> {
    cursor: schema::Cursor<I>,
    expect: Expect,
}

impl<I: schema::QuerySet> Prepare<I> {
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

impl<I: Instance> State<I> {
    pub(super) fn entry(&self) -> Option<links::Index> {
        match self.phase {
            Phase::Ready(entry)
            | Phase::CopyInActive(entry)
            | Phase::CopyOutActive(entry)
            | Phase::Retiring(entry) => Some(entry),
            Phase::Startup
            | Phase::Sasl { .. }
            | Phase::AwaitingReady
            | Phase::Preparing { .. }
            | Phase::Failed => None,
        }
    }

    pub(super) fn cancel<'d, const ID: u8>(
        &self,
        shared: &crate::port::Shared<'d, ID, I::Policy>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, KeyTag<ID>>> {
        match &self.phase {
            Phase::Sasl { scram } => {
                // SAFETY: this native state retains the slot admitted by this same Port.
                scram::Runtime::cancel(
                    unsafe { depot::raw::Proof::new((&shared.scram, scram.slot)) },
                    token,
                )
            }
            Phase::Startup
            | Phase::AwaitingReady
            | Phase::Preparing { .. }
            | Phase::Ready(_)
            | Phase::CopyInActive(_)
            | Phase::CopyOutActive(_)
            | Phase::Retiring(_)
            | Phase::Failed => None,
        }
    }
}

pub(super) enum Phase<I: Instance> {
    Startup,
    Sasl {
        scram: scram::Scram,
    },
    AwaitingReady,
    Preparing {
        remaining: Option<Prepare<I::Queries>>,
    },
    Ready(links::Index),
    CopyInActive(links::Index),
    CopyOutActive(links::Index),
    Retiring(links::Index),
    Failed,
}

const _: () = assert!(std::mem::size_of::<Prepare<()>>() <= 16);

impl<I: Instance> State<I> {
    pub(super) fn try_flush<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        sink: egress::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        input: Input,
    ) -> Result<(), crate::Error> {
        let region = driver.region_token();
        match &mut self.phase {
            state::Phase::Sasl { scram } => port.drive_scram(&sink, region, scram)?,
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => {
                let mut lane = replies::Lane::new(
                    port,
                    id,
                    Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, *entry)) }),
                    region,
                );
                let receive = match input {
                    Input::Empty => false,
                    Input::Partial => lane.current(self.batch)?.is_none(),
                    Input::Yield | Input::Blocked => true,
                };
                lane.set_receiving(receive);
                if matches!(self.phase, state::Phase::Ready(_))
                    && let Err(error) = lane.try_flush(port, &sink)
                {
                    port.shared.reconnect(id, error);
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

    pub(super) fn control<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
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
            _ => match self.phase {
                state::Phase::Startup | state::Phase::AwaitingReady | state::Phase::Sasl { .. } => {
                    self.startup(port, id, sink, driver, typ, data)
                }
                state::Phase::Preparing { remaining: None }
                    if typ == messages::Be::READY_FOR_QUERY =>
                {
                    self.prepared(port, id, driver.region_token(), data)
                }
                state::Phase::Preparing {
                    remaining: ref mut rest,
                } => state::Prepare::receive(rest, typ, data),
                state::Phase::Ready(entry)
                | state::Phase::CopyInActive(entry)
                | state::Phase::CopyOutActive(entry) => self.ready(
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
            self.fail(&port.shared, id, driver.region_token(), error);
        }
    }

    pub(super) fn server_error<'d, 'input, S: hold::raw::Retain<'d> + ?Sized, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        driver: &mut driver::Local<'d>,
        data: frame::Payload<'input, S>,
        pending: &mut flow::Pending<logic::Pending<'d>>,
        budget: &resident::Budget<'d>,
    ) -> Result<(), crate::Error> {
        let (plan, scope, fate) = reply::Plan::parse(data)?;
        match self.phase {
            state::Phase::Startup
            | state::Phase::AwaitingReady
            | state::Phase::Sasl { .. }
            | state::Phase::Preparing { .. } => {
                let report = plan.try_build(budget)?;
                self.retire(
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
            | state::Phase::CopyOutActive(entry) => self.reply_error(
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

    fn startup<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        sink: egress::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        typ: u8,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        use messages::Be;
        use payloads::AuthRequest;
        use state::Phase;

        let region = driver.region_token();
        let phase = &mut self.phase;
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

    fn prepared<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        token: &mut region::Token<region::Identity<'d>>,
        data: Wire<'_>,
    ) -> Result<(), crate::Error> {
        if !matches!(payloads::ready_status(data)?, poll::Status::Idle) {
            return Err(crate::Error::Protocol(Reason::ReadyUnknown));
        }
        let Some(depth) = port.depth(id, token) else {
            return Err(crate::Error::Protocol(Reason::PrepareReplies));
        };
        if depth != order::Depth::ZERO {
            return Err(crate::Error::Protocol(Reason::PrepareRetained));
        }
        let entry = port.shared.try_ready(id).map_err(crate::Error::Protocol)?;
        self.phase = state::Phase::Ready(entry.index());
        Ok(())
    }

    pub(super) fn ready<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        token: &mut region::Token<region::Identity<'d>>,
        typ: u8,
        data: Wire<'_>,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<(), crate::Error> {
        if !matches!(self.progress, state::Progress::Running) && typ != Be::PARAMETER_STATUS {
            return Err(crate::Error::UnexpectedReadyMessage(typ));
        }
        let copy = matches!(
            self.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        );
        match typ {
            Be::ROW_DESCRIPTION | Be::PARAMETER_DESCRIPTION if !copy => {}
            Be::PARAMETER_STATUS => payloads::parameter(data)?,
            Be::PARSE_COMPLETE | Be::BIND_COMPLETE | Be::NO_DATA | Be::PORTAL_SUSPENDED
                if !copy =>
            {
                payloads::empty(typ, data)?;
            }
            Be::COPY_DONE if matches!(self.phase, state::Phase::CopyOutActive(_)) => {
                payloads::empty(typ, data)?;
                self.phase = state::Phase::Ready(entry.index());
            }
            Be::COPY_IN_RESPONSE | Be::COPY_OUT_RESPONSE if !copy => {
                payloads::copy_format(data)?;
                self.phase = if typ == Be::COPY_IN_RESPONSE {
                    state::Phase::CopyInActive(entry.index())
                } else {
                    state::Phase::CopyOutActive(entry.index())
                };
            }
            Be::COMMAND_COMPLETE | Be::EMPTY_QUERY_RESPONSE => {
                let batch = self.batch;
                let mut queue = replies::Lane::new(port, id, entry, token);
                let lane = queue.lane;
                let selected = queue.ordered();
                let end = Tag::current(selected.tag(), batch).map(|tag| tag.map(Tag::kind));
                let found = if typ == Be::COMMAND_COMPLETE {
                    if matches!(end, Ok(Some(Kind::Required))) {
                        payloads::update(data)?
                    } else {
                        payloads::command(typ, data)?;
                        true
                    }
                } else {
                    payloads::empty(typ, data)?;
                    true
                };
                let Some(end) = end? else {
                    return Err(crate::Error::Protocol(Reason::CommandEmpty));
                };
                match end {
                    Kind::Command | Kind::Group(..) => {
                        let depth = Tag::complete(selected, lane);
                        queue.reindex(depth);
                    }
                    Kind::Last(..) => {
                        let depth = Tag::complete(selected, lane);
                        queue.reindex(depth);
                        self.progress = state::Progress::Complete;
                    }
                    Kind::Ready | Kind::Begin => {
                        self.progress = state::Progress::Complete;
                    }
                    Kind::Required => {
                        if typ == Be::EMPTY_QUERY_RESPONSE {
                            return Err(crate::Error::UnexpectedReadyMessage(typ));
                        }
                        self.progress = if found {
                            state::Progress::Complete
                        } else {
                            state::Progress::Missing
                        };
                    }
                    Kind::Commit => match data.as_slice() {
                        b"COMMIT\0" => self.progress = state::Progress::Complete,
                        b"ROLLBACK\0" => {
                            let depth = Tag::fail(selected, lane, &crate::Error::CommitRolledBack);
                            queue.after_failure(depth);
                            self.progress = state::Progress::Skipping;
                        }
                        _ => return Err(crate::Error::Protocol(Reason::CommitTag)),
                    },
                    Kind::Sync(_) => {
                        return Err(crate::Error::UnexpectedReadyMessage(typ));
                    }
                }
                if copy {
                    self.phase = state::Phase::Ready(entry.index());
                }
            }
            other => return Err(crate::Error::UnexpectedReadyMessage(other)),
        }
        Ok(())
    }

    pub(super) fn ready_status<'d, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        token: &mut region::Token<region::Identity<'d>>,
        data: Wire<'_>,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<poll::Status, crate::Error> {
        let copy = matches!(
            self.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        );
        let status = payloads::ready_status(data)?;
        match (status, entry.slot().access(id)) {
            (poll::Status::Transaction, Some(access::State::Reserved(_))) => {
                let batch = self.batch;
                let queue = replies::Lane::new(port, id, entry, token);
                if !matches!(queue.current(batch)?.map(Tag::kind), Some(Kind::Begin)) {
                    return Err(crate::Error::Protocol(Reason::TransactionLease));
                }
            }
            (poll::Status::Transaction, Some(access::State::Held(_))) => {}
            (poll::Status::Transaction, Some(access::State::Finalizing(_))) => {
                return Err(crate::Error::Protocol(Reason::TransactionOpen));
            }
            (poll::Status::Transaction, _) | (poll::Status::Idle, Some(access::State::Held(_))) => {
                return Err(crate::Error::Protocol(Reason::TransactionLease));
            }
            (poll::Status::Idle, _) => {}
        }
        if copy {
            self.phase = state::Phase::Ready(entry.index());
        }
        Ok(status)
    }

    pub(super) fn reply_error<'d, 'input, S: hold::raw::Retain<'d> + ?Sized, const ID: u8>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        driver: &mut driver::Local<'d>,
        plan: reply::Plan<'input, S>,
        pending: &mut flow::Pending<logic::Pending<'d>>,
        budget: &resident::Budget<'d>,
        scope: reply::Scope,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<(), crate::Error> {
        use crate::{api::results::group::Position, port::replies};

        let regions = driver.regions_mut();
        if matches!(
            self.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        ) {
            self.phase = state::Phase::Ready(entry.index());
        }
        let mut queue = replies::Lane::new(port, id, entry, &mut regions.0);
        let lane = queue.lane;
        let selected = queue.ordered();
        let Some(tag) = Tag::current(selected.tag(), self.batch)? else {
            let _report = plan.try_build(budget)?;
            self.retire(
                &port.shared,
                id,
                &mut regions.0,
                &mut crate::Error::Closed,
                Disposition::Reconnect,
            );
            return Ok(());
        };
        if let Some((group, command)) = tag.diagnostic() {
            let skipping = matches!(
                self.progress,
                state::Progress::Skipping | state::Progress::Unknown
            );
            let position = match scope {
                reply::Scope::Connection => Position::Connection,
                reply::Scope::Command | reply::Scope::Unknown if skipping => Position::Recovery,
                reply::Scope::Unknown => Position::Unknown,
                reply::Scope::Command => command,
            };
            regions
                .1
                .borrow_mut(group)
                .record(position, plan.as_slice())?;
            match position {
                Position::Recovery => return Ok(()),
                Position::Unknown => {
                    self.progress = state::Progress::Unknown;
                    return Ok(());
                }
                Position::Command(_) => {
                    if matches!(selected.front(), Front::Detached) {
                        let depth = Tag::complete(selected, lane);
                        queue.reindex(depth);
                    } else {
                        let depth = Tag::fail(selected, lane, &replies::GroupServer);
                        queue.after_failure(depth);
                    }
                }
                Position::Sync | Position::Connection => {}
            }
        } else {
            match selected.try_failure() {
                Ok(slot) => logic::Pending::try_publish(
                    pending,
                    entry,
                    lane,
                    slot,
                    plan.try_build(budget)?,
                )?,
                Err(Front::Detached) => {
                    queue.complete();
                }
                Err(Front::Empty) => return Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                Err(front) => return Err(crate::Error::ReplyFront(front)),
            }
        }
        match scope {
            reply::Scope::Connection => {
                self.retire(
                    &port.shared,
                    id,
                    &mut regions.0,
                    &mut crate::Error::Closed,
                    Disposition::Reconnect,
                );
            }
            reply::Scope::Command | reply::Scope::Unknown => {
                self.progress = state::Progress::Skipping;
            }
        }
        Ok(())
    }
}

impl<I: Instance> State<I> {
    #[cold]
    pub(super) fn fail<'d, const ID: u8>(
        &mut self,
        shared: &Shared<'d, ID, I::Policy>,
        conn: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
        mut error: crate::Error,
    ) {
        let fate = match self.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => error.startup(),
            state::Phase::Ready(_)
            | state::Phase::CopyInActive(_)
            | state::Phase::CopyOutActive(_)
            | state::Phase::Retiring(_)
            | state::Phase::Failed => Disposition::Reconnect,
        };
        self.retire(shared, conn, region, &mut error, fate);
        if fate == Disposition::Permanent {
            shared.signals.record_fatal(error);
        }
    }

    pub(super) fn retire<'d, const ID: u8>(
        &mut self,
        shared: &Shared<'d, ID, I::Policy>,
        conn: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) {
        if let Some(wake) = self.cancel(shared, region) {
            shared.wake(wake);
        }
        self.phase = self
            .entry()
            .map_or(state::Phase::Failed, state::Phase::Retiring);
        self.progress = state::Progress::Running;
        if let Some(wake) = shared.try_close(conn, cause, fate) {
            wake.wake();
        }
    }
}
