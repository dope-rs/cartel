use cartel_core::reply::order::Front;
use dope::manifold::client::session::response::work;

use crate::{
    port::{Instance, Port, replies, replies::Kind},
    protocol::{
        self,
        logic::{Context, state},
        runtime::tx::poll,
    },
};

pub(super) fn try_settle<'life, 'd: 'life, I: Instance, const ID: u8>(
    port: &'life Port<'d, I, ID>,
    ctx: &mut Context<'_, 'd, I, ID>,
    status: poll::Status,
    work: &mut impl work::Admission,
) -> Result<bool, crate::Error> {
    use state::Progress::{Complete, Missing, Running, Skipping, Unknown};

    let entry = ctx
        .state
        .entry()
        .ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    // SAFETY: the connection retains the Ready index admitted by this same Port.
    let entry = protocol::runtime::ready::Entry::from_source(unsafe {
        o3::depot::raw::Proof::new((&port.shared, entry))
    });
    let progress = ctx.state.progress;
    let batch = ctx.state.batch;
    let conn = ctx.conn_id;
    let regions = ctx.parts().driver.into_regions();
    let mut lane = replies::Lane::new(port, conn, entry, &mut regions.0);
    let orders = lane.lane;
    let depth = match progress {
        Complete | Missing => {
            if !work.admit() {
                return Ok(false);
            }
            // Command completion leaves this order at the front, or its paired
            // Sync after the last group command. Detachment preserves the order.
            let selected = lane.ordered();
            if matches!(progress, Complete) || matches!(selected.front(), Front::Detached) {
                Some(replies::Tag::complete(selected, orders))
            } else {
                replies::Tag::fail(selected, orders, &crate::Error::NotFound)
            }
        }
        Running => {
            if lane.current(batch)?.is_some() {
                return Err(crate::Error::Protocol(protocol::Reason::ReadyUnknown));
            }
            None
        }
        Skipping | Unknown => loop {
            let selected = lane.ordered();
            let Some(tag) = replies::Tag::current(selected.tag(), batch)? else {
                break None;
            };
            let diagnostic = if matches!(progress, Unknown) {
                Some(
                    tag.diagnostic()
                        .ok_or(crate::Error::Protocol(protocol::Reason::GroupReply))?,
                )
            } else {
                None
            };
            if !work.admit() {
                return Ok(false);
            }
            let sync = matches!(tag.kind(), Kind::Sync(_));
            let server = diagnostic
                .is_some_and(|(group, position)| regions.1.borrow_mut(group).resolve(position));
            if sync {
                break Some(replies::Tag::complete(selected, orders));
            }
            let depth = if matches!(selected.front(), Front::Detached) {
                Some(replies::Tag::complete(selected, orders))
            } else if server {
                replies::Tag::fail(selected, orders, &replies::GroupServer)
            } else {
                replies::Tag::fail(selected, orders, &crate::Error::Skipped)
            };
            lane.after_failure(depth);
        },
    };
    let depth = depth.unwrap_or_else(|| lane.depth());
    let settled = lane
        .settle(status, depth)
        .ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    ctx.state.progress = Running;
    ctx.state.batch = batch.next();
    if matches!(settled, poll::Readiness::Pending) {
        return Err(crate::Error::Protocol(protocol::Reason::TransactionOpen));
    }
    Ok(true)
}
