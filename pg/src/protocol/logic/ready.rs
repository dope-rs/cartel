use cartel_core::reply::{input::Target, order::Front, usage};
use o3::buffer::{self, hold};

use crate::{
    port::{
        Disposition, Instance, Port,
        pool::access,
        replies::{Kind, Tag},
    },
    protocol::{
        Reason, Wire, frame,
        logic::{self, Context, payloads, state},
        messages::Be,
        runtime::{ready::Entry, tx::poll},
    },
    reply,
};

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    /// Command completion retains Ready replies until Sync resolves the transaction.
    pub(super) fn ready(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        typ: u8,
        data: Wire<'_>,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<Option<poll::Status>, crate::Error> {
        if !matches!(ctx.state.progress, state::Progress::Running)
            && !matches!(typ, Be::PARAMETER_STATUS | Be::READY_FOR_QUERY)
        {
            return Err(crate::Error::UnexpectedReadyMessage(typ));
        }
        let copy = matches!(
            ctx.state.phase,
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
            Be::COPY_DONE if matches!(ctx.state.phase, state::Phase::CopyOutActive(_)) => {
                payloads::empty(typ, data)?;
                ctx.state.phase = state::Phase::Ready(entry.index());
            }
            Be::COPY_IN_RESPONSE | Be::COPY_OUT_RESPONSE if !copy => {
                payloads::copy_format(data)?;
                ctx.state.phase = if typ == Be::COPY_IN_RESPONSE {
                    state::Phase::CopyInActive(entry.index())
                } else {
                    state::Phase::CopyOutActive(entry.index())
                };
            }
            Be::COMMAND_COMPLETE | Be::EMPTY_QUERY_RESPONSE => {
                let batch = ctx.state.batch;
                let mut queue =
                    crate::port::replies::Lane::new(self, ctx.conn_id, entry, ctx.region());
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
                        ctx.state.progress = state::Progress::Complete;
                    }
                    Kind::Ready | Kind::Begin => {
                        ctx.state.progress = state::Progress::Complete;
                    }
                    Kind::Required => {
                        if typ == Be::EMPTY_QUERY_RESPONSE {
                            return Err(crate::Error::UnexpectedReadyMessage(typ));
                        }
                        ctx.state.progress = if found {
                            state::Progress::Complete
                        } else {
                            state::Progress::Missing
                        };
                    }
                    Kind::Commit => match data.as_slice() {
                        b"COMMIT\0" => ctx.state.progress = state::Progress::Complete,
                        b"ROLLBACK\0" => {
                            let depth = Tag::fail(selected, lane, &crate::Error::CommitRolledBack);
                            queue.after_failure(depth);
                            ctx.state.progress = state::Progress::Skipping;
                        }
                        _ => return Err(crate::Error::Protocol(Reason::CommitTag)),
                    },
                    Kind::Sync(_) => {
                        return Err(crate::Error::UnexpectedReadyMessage(typ));
                    }
                }
                if copy {
                    ctx.state.phase = state::Phase::Ready(entry.index());
                }
            }
            Be::READY_FOR_QUERY => {
                let status = payloads::ready_status(data)?;
                match (status, entry.slot().access(ctx.conn_id)) {
                    (poll::Status::Transaction, Some(access::State::Reserved(_))) => {
                        let batch = ctx.state.batch;
                        let queue =
                            crate::port::replies::Lane::new(self, ctx.conn_id, entry, ctx.region());
                        if !matches!(queue.current(batch)?.map(Tag::kind), Some(Kind::Begin)) {
                            return Err(crate::Error::Protocol(Reason::TransactionLease));
                        }
                    }
                    (poll::Status::Transaction, Some(access::State::Held(_))) => {}
                    (poll::Status::Transaction, Some(access::State::Finalizing(_))) => {
                        return Err(crate::Error::Protocol(Reason::TransactionOpen));
                    }
                    (poll::Status::Transaction, _)
                    | (poll::Status::Idle, Some(access::State::Held(_))) => {
                        return Err(crate::Error::Protocol(Reason::TransactionLease));
                    }
                    (poll::Status::Idle, _) => {}
                }
                if copy {
                    ctx.state.phase = state::Phase::Ready(entry.index());
                }
                return Ok(Some(status));
            }
            other => return Err(crate::Error::UnexpectedReadyMessage(other)),
        }
        Ok(None)
    }

    pub(super) fn push<'id, 'input, R: buffer::Cursor + hold::raw::Retain<'d>>(
        &self,
        frame: frame::Complete<'id, 'input, 'd, R>,
        entry: Entry<'_, 'd, ID, I::Policy>,
        ctx: &mut Context<'_, 'd, I, ID>,
    ) -> frame::Item<'id, Result<Option<logic::Pending<'d>>, crate::Error>>
    where
        'd: 'input,
    {
        use crate::port::replies;

        let batch = ctx.state.batch;
        let mut queue = replies::Lane::new(self, ctx.conn_id, entry, ctx.region());
        let selected = queue.ordered();
        let result = match Tag::current(selected.tag(), batch) {
            Err(error) => Err(error),
            Ok(None) => Err(crate::Error::Protocol(Reason::RowEmpty)),
            Ok(Some(tag)) if matches!(tag.kind(), Kind::Sync(_)) => {
                match selected.front() {
                    Front::Detached => Ok(None),
                    Front::Open | Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
                    Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                }
            }
            Ok(Some(_)) => match selected.input() {
                Ok(Target::Collected(target)) => {
                    let ((data, rows), end) = frame.collected()?;
                    let result = Self::row_result::<_, _, true>(
                        target.try_build(replies::Run::new(data, rows, self.retention_headroom)),
                    );
                    return Ok((result, end));
                }
                Ok(Target::Single(target)) => {
                    let (data, end) = frame.try_payload()?;
                    let result = Self::row_result::<_, _, false>(
                        target.try_build(replies::RowPlan::row(data, self.retention_headroom)),
                    );
                    return Ok((result, end));
                }
                Ok(Target::Discard) => Ok(None),
                Err(front) => Self::row_front(front),
            },
        };
        Ok((result, frame.try_payload()?.1))
    }

    fn row_front(front: Front) -> Result<Option<logic::Pending<'d>>, crate::Error> {
        match front {
            Front::Detached => Ok(None),
            Front::Denied => Err(crate::Error::Protocol(Reason::CommandData)),
            Front::Empty => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
            Front::Open => Err(crate::Error::ReplyFront(front)),
        }
    }

    fn row_result<B, V, const COLLECTED: bool>(
        result: Result<(), usage::PushError<B, (B, hold::Error), V>>,
    ) -> Result<Option<logic::Pending<'d>>, crate::Error>
    where
        B: usage::Build<V, Error = (B, hold::Error)>,
        V: usage::Footprint + Into<crate::port::replies::Row<'d>>,
    {
        match result {
            Ok(()) => Ok(None),
            Err(usage::PushError::Backpressure { builder, cause }) => {
                if COLLECTED {
                    Err(crate::Error::ReplyCapacity(usage::Capacity::Unavailable(cause)))
                } else {
                    <B as usage::Build<V>>::try_build(builder)
                        .map(|row| Some(logic::Pending::reply(Ok(row.into()))))
                        .map_err(|(_, error)| crate::Error::ResponseRetention(error))
                }
            }
            Err(usage::PushError::Capacity { cause, .. }) => {
                Err(crate::Error::ReplyCapacity(cause))
            }
            Err(usage::PushError::Front { front, .. }) => Self::row_front(front),
            Err(usage::PushError::Build((_, error))) => {
                Err(crate::Error::ResponseRetention(error))
            }
            Err(usage::PushError::Footprint {
                declared: plan,
                actual,
                ..
            }) => Err(crate::Error::ReplyFootprint {
                declared: plan,
                actual,
            }),
        }
    }

    pub(super) fn reply_error<'input, R: buffer::Cursor + hold::raw::Retain<'d>>(
        &self,
        ctx: &mut Context<'_, 'd, I, ID>,
        plan: reply::Plan<'input, 'd, R>,
        scope: reply::Scope,
        entry: Entry<'_, 'd, ID, I::Policy>,
    ) -> Result<Option<logic::Pending<'d>>, crate::Error>
    where
        'd: 'input,
    {
        use crate::{api::results::group::Position, port::replies};

        let parts = ctx.parts();
        let regions = parts.driver.into_regions();
        if matches!(
            parts.state.phase,
            state::Phase::CopyInActive(_) | state::Phase::CopyOutActive(_)
        ) {
            parts.state.phase = state::Phase::Ready(entry.index());
        }
        let mut queue = replies::Lane::new(self, parts.conn_id, entry, &mut regions.0);
        let lane = queue.lane;
        let selected = queue.ordered();
        let Some(tag) = Tag::current(selected.tag(), parts.state.batch)? else {
            let _diagnostic = plan.try_build()?;
            self.server_closed(ctx, Disposition::Reconnect);
            return Ok(None);
        };
        let pending = if let Some((group, command)) = tag.diagnostic() {
            let skipping = matches!(
                parts.state.progress,
                state::Progress::Skipping | state::Progress::Unknown
            );
            let position = match scope {
                reply::Scope::Connection => Position::Connection,
                reply::Scope::Command | reply::Scope::Unknown if skipping => Position::Recovery,
                reply::Scope::Unknown => Position::Unknown,
                reply::Scope::Command => command,
            };
            regions.1.borrow_mut(group).record(position, plan)?;
            match position {
                Position::Recovery => return Ok(None),
                Position::Unknown => {
                    parts.state.progress = state::Progress::Unknown;
                    return Ok(None);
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
            None
        } else {
            match selected.try_failure() {
                Ok(slot) => logic::Pending::try_publish(entry, lane, slot, plan.try_build()?)?,
                Err(Front::Detached) => {
                    queue.complete();
                    None
                }
                Err(Front::Empty) => return Err(crate::Error::Protocol(Reason::ReadyUnknown)),
                Err(front) => return Err(crate::Error::ReplyFront(front)),
            }
        };
        match scope {
            reply::Scope::Connection => {
                self.server_closed(ctx, Disposition::Reconnect);
            }
            reply::Scope::Command | reply::Scope::Unknown => {
                parts.state.progress = state::Progress::Skipping;
            }
        }
        Ok(pending)
    }
}
