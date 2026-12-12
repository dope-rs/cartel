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
        Reason, Wire, frame,
        logic::{self, payloads, sealed, startup::Startup, state},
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
};
use std::mem::MaybeUninit;

pub struct State<'p, 'd, I: Instance, const ID: u8> {
    pub(super) phase: Phase<'p, 'd, I, ID>,
    pub(super) progress: Progress,
    pub(super) batch: replies::Batch,
}

impl<I: Instance, const ID: u8> Default for State<'_, '_, I, ID> {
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
            Phase::Ready(entry) | Phase::Retiring(entry) => Some(entry),
            Phase::Startup
            | Phase::Sasl { .. }
            | Phase::AwaitingReady
            | Phase::Preparing { .. }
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
            state::Phase::Ready(entry) => {
                let mut lane = replies::Lane::new(port, id, *entry, region);
                let receive = match input {
                    Input::Empty => false,
                    Input::Partial => lane.current(self.batch)?.is_none(),
                    Input::Yield | Input::Blocked => true,
                };
                lane.set_receive(receive);
                if let Err(error) = lane.try_flush(port, &sink) {
                    port.shared.reconnect::<true>(id, error);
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
        match typ {
            Be::ROW_DESCRIPTION | Be::PARAMETER_DESCRIPTION => {}
            Be::PARAMETER_STATUS => payloads::parameter(data)?,
            Be::PARSE_COMPLETE | Be::BIND_COMPLETE | Be::NO_DATA | Be::PORTAL_SUSPENDED => {
                payloads::empty(typ, data)?;
            }
            Be::COMMAND_COMPLETE | Be::EMPTY_QUERY_RESPONSE => {
                let mut queue = replies::Lane::new(port, id, entry, token);
                let lane = queue.lane;
                let selected = queue.ordered();
                let end = Tag::current(selected.tag(), self.batch).map(|tag| tag.map(Tag::kind));
                let validate = || match typ {
                    Be::COMMAND_COMPLETE => payloads::command(typ, data),
                    _ => payloads::empty(typ, data),
                };
                match end {
                    Ok(Some(kind @ (Kind::Command | Kind::Group(..) | Kind::Last(..)))) => {
                        let last = matches!(kind, Kind::Last(..));
                        validate()?;
                        let depth = Tag::complete(selected, lane);
                        queue.reindex(depth);
                        if last {
                            self.progress = Progress::Complete;
                        }
                    }
                    Ok(Some(Kind::Ready | Kind::Each(_) | Kind::Begin)) => {
                        validate()?;
                        self.progress = Progress::Complete;
                    }
                    Ok(Some(Kind::Required | Kind::EachRequired(_)))
                        if typ == Be::COMMAND_COMPLETE =>
                    {
                        self.progress = if payloads::update(data)? {
                            Progress::Complete
                        } else {
                            Progress::Missing
                        };
                    }
                    Ok(Some(Kind::Commit)) => {
                        let body = data.as_slice();
                        self.progress = match typ {
                            Be::COMMAND_COMPLETE if body == b"COMMIT\0" => Progress::Complete,
                            Be::COMMAND_COMPLETE if body == b"ROLLBACK\0" => {
                                let depth =
                                    Tag::fail(selected, lane, &crate::Error::CommitRolledBack);
                                queue.failed(depth);
                                Progress::Skipping
                            }
                            _ => {
                                validate()?;
                                return Err(crate::Error::Protocol(Reason::CommitTag));
                            }
                        };
                    }
                    Err(_)
                    | Ok(None | Some(Kind::Required | Kind::EachRequired(_) | Kind::Sync(_))) => {
                        validate()?;
                        return Err(match end? {
                            Some(_) => crate::Error::UnexpectedReadyMessage(typ),
                            None => crate::Error::Protocol(Reason::CommandEmpty),
                        });
                    }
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
        Ok(status)
    }

    pub(super) fn server_error<'input, S: hold::raw::Retain<'d> + ?Sized>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        driver: &mut driver::Local<'d>,
        data: frame::Payload<'input, S>,
        pending: &mut response::raw::Pending<logic::Pending<'d>>,
        budget: &resident::Budget<'d, S::Payer>,
    ) -> Result<(), crate::Error> {
        use crate::api::results::group::Position;

        let (plan, scope, fate) = reply::Plan::parse(data)?;
        let mut storage = MaybeUninit::uninit();
        let mut entry = match self.phase {
            Phase::Ready(entry) => entry,
            Phase::Startup
            | Phase::AwaitingReady
            | Phase::Sasl { .. }
            | Phase::Preparing { .. } => {
                let report = reply::raw::try_build(plan, budget, &mut storage)?;
                self.retire(
                    &port.shared,
                    id,
                    driver.region_token(),
                    &mut crate::Error::Closed,
                    fate,
                );
                if fate == Disposition::Permanent {
                    port.shared.signals.record_reply(report.into_inner());
                }
                return Ok(());
            }
            Phase::Retiring(_) | Phase::Failed => return Ok(()),
        };
        let regions = driver.regions_mut();
        let mut queue = replies::Lane::new(port, id, entry, &mut regions.0);
        let lane = queue.lane;
        let mut selected = queue.ordered();
        let Some(tag) = Tag::current(selected.tag(), self.batch)? else {
            let _report = reply::raw::try_build(plan, budget, &mut storage)?;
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
                    let depth = Tag::fail(selected, lane, &replies::GroupServer);
                    queue.failed(depth);
                }
                Position::Sync | Position::Connection => {}
            }
        } else {
            match selected.try_failure() {
                Ok(slot) => {
                    let report = reply::raw::try_build(plan, budget, &mut storage)?;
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
                    let depth = Tag::complete(selected, lane);
                    queue.reindex(depth);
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

impl<'d, I: Instance, const ID: u8> State<'_, 'd, I, ID> {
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
            state::Phase::Ready(_) | state::Phase::Retiring(_) | state::Phase::Failed => {
                Disposition::Reconnect
            }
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
        sealed::cancel(self, shared, region);
        self.phase = self
            .entry()
            .map_or(state::Phase::Failed, state::Phase::Retiring);
        self.progress = state::Progress::Running;
        ready::raw::Entry::close::<true, false>(shared, conn, cause, fate);
    }
}
