use cartel_core::reply::order::Front;
use dope::{
    core::{driver, driver::route::KeyTag},
    manifold::client::{conn, session::response::flow},
};
use o3::base::cell::region;
use o3::buffer::{hold, resident};

use crate::{
    port::{
        Disposition, Instance, Port,
        pool::access,
        replies::{Kind, Tag},
    },
    protocol::{
        Reason, Wire,
        logic::{self, State, payloads, state},
        messages::Be,
        runtime::{ready::Entry, tx::poll},
    },
    reply,
};

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    /// Command completion retains Ready replies until Sync resolves the transaction.
    pub(super) fn ready(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        token: &mut region::Token<region::Identity<'d>>,
        typ: u8,
        data: Wire<'_>,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<(), crate::Error> {
        if !matches!(state.progress, state::Progress::Running) && typ != Be::PARAMETER_STATUS {
            return Err(crate::Error::UnexpectedReadyMessage(typ));
        }
        let copy = matches!(
            state.phase,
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
            Be::COPY_DONE if matches!(state.phase, state::Phase::CopyOutActive(_)) => {
                payloads::empty(typ, data)?;
                state.phase = state::Phase::Ready(entry.index());
            }
            Be::COPY_IN_RESPONSE | Be::COPY_OUT_RESPONSE if !copy => {
                payloads::copy_format(data)?;
                state.phase = if typ == Be::COPY_IN_RESPONSE {
                    state::Phase::CopyInActive(entry.index())
                } else {
                    state::Phase::CopyOutActive(entry.index())
                };
            }
            Be::COMMAND_COMPLETE | Be::EMPTY_QUERY_RESPONSE => {
                let batch = state.batch;
                let mut queue = crate::port::replies::Lane::new(self, id, entry, token);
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
                        state.progress = state::Progress::Complete;
                    }
                    Kind::Ready | Kind::Begin => {
                        state.progress = state::Progress::Complete;
                    }
                    Kind::Required => {
                        if typ == Be::EMPTY_QUERY_RESPONSE {
                            return Err(crate::Error::UnexpectedReadyMessage(typ));
                        }
                        state.progress = if found {
                            state::Progress::Complete
                        } else {
                            state::Progress::Missing
                        };
                    }
                    Kind::Commit => match data.as_slice() {
                        b"COMMIT\0" => state.progress = state::Progress::Complete,
                        b"ROLLBACK\0" => {
                            let depth = Tag::fail(selected, lane, &crate::Error::CommitRolledBack);
                            queue.after_failure(depth);
                            state.progress = state::Progress::Skipping;
                        }
                        _ => return Err(crate::Error::Protocol(Reason::CommitTag)),
                    },
                    Kind::Sync(_) => {
                        return Err(crate::Error::UnexpectedReadyMessage(typ));
                    }
                }
                if copy {
                    state.phase = state::Phase::Ready(entry.index());
                }
            }
            other => return Err(crate::Error::UnexpectedReadyMessage(other)),
        }
        Ok(())
    }

    pub(super) fn ready_status(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        token: &mut region::Token<region::Identity<'d>>,
        data: Wire<'_>,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<poll::Status, crate::Error> {
        let copy = matches!(
            state.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        );
        let status = payloads::ready_status(data)?;
        match (status, entry.slot().access(id)) {
            (poll::Status::Transaction, Some(access::State::Reserved(_))) => {
                let batch = state.batch;
                let queue = crate::port::replies::Lane::new(self, id, entry, token);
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
            state.phase = state::Phase::Ready(entry.index());
        }
        Ok(status)
    }

    pub(super) fn reply_error<'input, S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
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
            state.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        ) {
            state.phase = state::Phase::Ready(entry.index());
        }
        let mut queue = replies::Lane::new(self, id, entry, &mut regions.0);
        let lane = queue.lane;
        let selected = queue.ordered();
        let Some(tag) = Tag::current(selected.tag(), state.batch)? else {
            let _diagnostic = plan.try_build(budget)?;
            state.retire(
                &self.shared,
                id,
                &mut regions.0,
                &mut crate::Error::Closed,
                Disposition::Reconnect,
            );
            return Ok(());
        };
        if let Some((group, command)) = tag.diagnostic() {
            let skipping = matches!(
                state.progress,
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
                    state.progress = state::Progress::Unknown;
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
                state.retire(
                    &self.shared,
                    id,
                    &mut regions.0,
                    &mut crate::Error::Closed,
                    Disposition::Reconnect,
                );
            }
            reply::Scope::Command | reply::Scope::Unknown => {
                state.progress = state::Progress::Skipping;
            }
        }
        Ok(())
    }
}
