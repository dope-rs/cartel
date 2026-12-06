use crate::{
    port::{
        self, Disposition, Instance, ready,
        replies::{self, Kind, Tag, groups},
        requests,
        sessions::{
            Shared,
            peers::{self, Status},
        },
    },
    protocol::{
        Reason, Wire,
        logic::{self, payloads, startup::Startup, state},
        messages::Be,
        scram,
    },
    reply,
};
use cartel_core::reply::{order::Front, usage::Acquire};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::{
        client::{
            conn,
            session::{Input, response},
        },
        network::conn::egress::metadata,
    },
};
use o3::{
    base::cell::region,
    buffer::{hold, resident},
    depot,
    mem::slot,
};
use std::mem::MaybeUninit;

pub struct State<'p, 'd, I: Instance, const ID: u8> {
    pub(super) phase: Phase<'p, 'd, I, ID>,
    pub(super) progress: Progress,
    pub(super) batch: replies::Batch,
}

impl<'p, 'd, I: Instance, const ID: u8> Default for State<'p, 'd, I, ID> {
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

impl<'p, 'd, I: Instance, const ID: u8> State<'p, 'd, I, ID> {
    pub(super) fn entry(&self) -> Option<ready::raw::Entry<'p, 'd, ID, I::Policy>> {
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

    pub(super) fn cancel(
        &self,
        shared: &Shared<'d, ID, I::Policy>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, KeyTag<ID>>> {
        match &self.phase {
            Phase::Sasl { scram } => {
                // SAFETY: this native state retains the slot admitted by this same Port.
                crate::port::raw::Scram::cancel(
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

pub(super) enum Phase<'p, 'd, I: Instance, const ID: u8> {
    Startup,
    Sasl {
        scram: scram::Scram,
    },
    AwaitingReady,
    Preparing {
        remaining: Option<Startup<I::Queries>>,
    },
    Ready(ready::raw::Entry<'p, 'd, ID, I::Policy>),
    CopyInActive(ready::raw::Entry<'p, 'd, ID, I::Policy>),
    CopyOutActive(ready::raw::Entry<'p, 'd, ID, I::Policy>),
    Retiring(ready::raw::Entry<'p, 'd, ID, I::Policy>),
    Failed,
}

const _: () = assert!(std::mem::size_of::<Startup<()>>() <= 16);

impl<'p, 'd, I: Instance, const ID: u8> State<'p, 'd, I, ID> {
    pub(super) fn try_flush(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        sink: metadata::Queue<'_, 'd, requests::Frame<'d>>,
        driver: &mut driver::Local<'d>,
        input: Input,
    ) -> Result<(), crate::Error> {
        let region = driver.region_token();
        match &mut self.phase {
            state::Phase::Sasl { scram } => port.drive_scram(&sink, region, scram)?,
            state::Phase::Ready(entry)
            | state::Phase::CopyInActive(entry)
            | state::Phase::CopyOutActive(entry) => {
                let mut lane = replies::Lane::new(port, id, *entry, region);
                let receive = match input {
                    Input::Empty => false,
                    Input::Partial => lane.current(self.batch)?.is_none(),
                    Input::Yield | Input::Blocked => true,
                };
                lane.set_receive(receive);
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

    pub(super) fn ready(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        token: &mut region::Token<region::Identity<'d>>,
        typ: u8,
        data: Wire<'_>,
        entry: ready::raw::Entry<'p, 'd, ID, I::Policy>,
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
                self.phase = state::Phase::Ready(entry);
            }
            Be::COPY_IN_RESPONSE | Be::COPY_OUT_RESPONSE if !copy => {
                payloads::copy_format(data)?;
                self.phase = if typ == Be::COPY_IN_RESPONSE {
                    state::Phase::CopyInActive(entry)
                } else {
                    state::Phase::CopyOutActive(entry)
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
                            queue.failed(depth);
                            self.progress = state::Progress::Skipping;
                        }
                        _ => return Err(crate::Error::Protocol(Reason::CommitTag)),
                    },
                    Kind::Sync(_) => {
                        return Err(crate::Error::UnexpectedReadyMessage(typ));
                    }
                }
                if copy {
                    self.phase = state::Phase::Ready(entry);
                }
            }
            other => return Err(crate::Error::UnexpectedReadyMessage(other)),
        }
        Ok(())
    }

    pub(super) fn ready_status(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        token: &mut region::Token<region::Identity<'d>>,
        data: Wire<'_>,
        entry: ready::raw::Entry<'p, 'd, ID, I::Policy>,
    ) -> Result<Status, crate::Error> {
        let copy = matches!(
            self.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        );
        let status = payloads::ready_status(data)?;
        match (status, entry.slot().access(id)) {
            (Status::Transaction, Some((peers::Kind::Reserved, _))) => {
                let batch = self.batch;
                let queue = replies::Lane::new(port, id, entry, token);
                if !matches!(queue.current(batch)?.map(Tag::kind), Some(Kind::Begin)) {
                    return Err(crate::Error::Protocol(Reason::TransactionLease));
                }
            }
            (Status::Transaction, Some((peers::Kind::Held, _))) => {}
            (Status::Transaction, Some((peers::Kind::Finalizing, _))) => {
                return Err(crate::Error::Protocol(Reason::TransactionOpen));
            }
            (Status::Transaction, _) | (Status::Idle, Some((peers::Kind::Held, _))) => {
                return Err(crate::Error::Protocol(Reason::TransactionLease));
            }
            (Status::Idle, _) => {}
        }
        if copy {
            self.phase = state::Phase::Ready(entry);
        }
        Ok(status)
    }

    pub(super) fn server_error<'input, S: hold::raw::Retain<'d> + ?Sized>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        driver: &mut driver::Local<'d>,
        data: crate::protocol::frame::Payload<'input, S>,
        pending: &mut response::raw::Pending<logic::Pending<'d>>,
        budget: &resident::Budget<'d>,
    ) -> Result<(), crate::Error> {
        use crate::{api::results::group::Position, port::replies};

        let (plan, scope, fate) = reply::Plan::parse(data)?;
        let mut entry = match self.phase {
            Phase::Ready(entry) => entry,
            Phase::CopyInActive(entry) | Phase::CopyOutActive(entry) => {
                self.phase = Phase::Ready(entry);
                entry
            }
            Phase::Startup
            | Phase::AwaitingReady
            | Phase::Sasl { .. }
            | Phase::Preparing { .. } => {
                let report = plan.try_build(budget)?;
                self.retire(
                    &port.shared,
                    id,
                    driver.region_token(),
                    &mut crate::Error::Closed,
                    fate,
                );
                if fate == Disposition::Permanent {
                    port.shared.signals.record_reply(report);
                }
                return Ok(());
            }
            Phase::Retiring(_) | Phase::Failed => return Ok(()),
        };
        let regions = driver.regions_mut();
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
        if let Some((group, command)) = groups::raw::Collector::diagnostic(tag) {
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
            regions.1.borrow_mut(group).record(position, &plan)?;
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
                        queue.failed(depth);
                    }
                }
                Position::Sync | Position::Connection => {}
            }
        } else {
            match selected.try_failure() {
                Ok(slot) => {
                    let mut storage = MaybeUninit::uninit();
                    let report =
                        slot::raw::Vacant::new(&mut storage).insert(plan.try_build(budget)?);
                    match port::raw::try_report(slot, lane, report) {
                        Ok(depth) => entry.reindex(depth),
                        Err((Acquire::Backpressure(_), report)) => {
                            *pending = logic::Pending::blocked(report.into_inner());
                        }
                        Err((Acquire::Capacity(cause), _)) => {
                            return Err(crate::Error::ReplyCapacity(cause));
                        }
                    };
                }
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

impl<'p, 'd, I: Instance, const ID: u8> State<'p, 'd, I, ID> {
    #[cold]
    pub(super) fn fail(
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

    pub(super) fn retire(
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
