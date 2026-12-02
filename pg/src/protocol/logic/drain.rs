use cartel_core::reply::order::Front;
use dope::{
    core::{driver, driver::route::KeyTag},
    manifold::client::{conn, session::response::work},
};

use crate::{
    port::{Instance, Port, replies, replies::Kind},
    protocol::{
        self,
        logic::{State, state},
        runtime::tx::poll,
    },
};

pub(super) fn try_settle<'life, 'd: 'life, const ADMITTED: bool, I: Instance, const ID: u8>(
    port: &'life Port<'d, I, ID>,
    conn: conn::Id<'d, KeyTag<ID>>,
    state: &mut State<I>,
    driver: &mut driver::Local<'d>,
    status: poll::Status,
    work: &mut impl work::Admission,
) -> Result<bool, crate::Error> {
    use state::Progress::{Complete, Missing, Running, Skipping, Unknown};

    let entry = state
        .entry()
        .ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    // SAFETY: the connection retains the Ready index admitted by this same Port.
    let entry = protocol::runtime::ready::Entry::from_source(unsafe {
        o3::depot::raw::Proof::new((&port.shared, entry))
    });
    let progress = state.progress;
    let batch = state.batch;
    let regions = driver.regions_mut();
    let mut lane = replies::Lane::new(port, conn, entry, &mut regions.0);
    let orders = lane.lane;
    let depth = match progress {
        Complete | Missing => {
            if !ADMITTED && !work.admit() {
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
        Skipping | Unknown => 'orders: {
            let mut selected = lane.ordered();
            let Some(mut tag) = replies::Tag::current(selected.tag(), batch)? else {
                break 'orders None;
            };
            let mut diagnostic = if matches!(progress, Unknown) {
                Some(
                    tag.diagnostic()
                        .ok_or(crate::Error::Protocol(protocol::Reason::GroupReply))?,
                )
            } else {
                None
            };
            if !ADMITTED && !work.admit() {
                return Ok(false);
            }
            loop {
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
                selected = lane.ordered();
                let Some(next) = replies::Tag::current(selected.tag(), batch)? else {
                    break None;
                };
                tag = next;
                diagnostic = if matches!(progress, Unknown) {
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
            }
        }
    };
    let depth = depth.unwrap_or_else(|| lane.depth());
    let settled = lane
        .settle(status, depth)
        .ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    state.progress = Running;
    state.batch = batch.next();
    if matches!(settled, poll::Readiness::Pending) {
        return Err(crate::Error::Protocol(protocol::Reason::TransactionOpen));
    }
    Ok(true)
}
