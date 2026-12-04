use crate::{
    port::{
        Instance, Port,
        ready::entries::Entry,
        replies::{self, Kind},
        sessions::peers::{Readiness, Status},
    },
    protocol::{
        self,
        logic::{State, state},
    },
};
use cartel_core::reply::order::Front;
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::client::{conn, session::response::work},
};
use o3::depot;

pub(super) fn try_settle<'life, 'd: 'life, const ADMITTED: bool, I: Instance, const ID: u8>(
    port: &'life Port<'d, I, ID>,
    conn: conn::Id<'d, KeyTag<ID>>,
    state: &mut State<I>,
    driver: &mut driver::Local<'d>,
    status: Status,
    work: &mut impl work::Admission,
) -> Result<bool, crate::Error> {
    use state::Progress::{Complete, Missing, Running, Skipping, Unknown};

    let entry = state
        .entry()
        .ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    // SAFETY: the connection retains the Ready index admitted by this same Port.
    let entry = Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, entry)) });
    let progress = state.progress;
    let batch = state.batch;
    let regions = driver.regions_mut();
    let mut lane = replies::Lane::new(port, conn, entry, &mut regions.0);
    let orders = lane.lane;
    let depth = match progress {
        Complete | Missing => {
            if !ADMITTED && work.admit().is_pending() {
                return Ok(false);
            }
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
            let mut fault = if matches!(progress, Unknown) {
                Some(
                    tag.diagnostic()
                        .ok_or(crate::Error::Protocol(protocol::Reason::GroupReply))?,
                )
            } else {
                None
            };
            if !ADMITTED && work.admit().is_pending() {
                return Ok(false);
            }
            loop {
                let sync = matches!(tag.kind(), Kind::Sync(_));
                let server = if let Some((group, position)) = fault
                    && let Some(target) = regions.1.borrow_mut(group).unresolved()
                {
                    *target = position;
                    true
                } else {
                    false
                };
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
                lane.failed(depth);
                selected = lane.ordered();
                let Some(next) = replies::Tag::current(selected.tag(), batch)? else {
                    break None;
                };
                tag = next;
                fault = if matches!(progress, Unknown) {
                    Some(
                        tag.diagnostic()
                            .ok_or(crate::Error::Protocol(protocol::Reason::GroupReply))?,
                    )
                } else {
                    None
                };
                if work.admit().is_pending() {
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
    if matches!(settled, Readiness::Pending) {
        return Err(crate::Error::Protocol(protocol::Reason::TransactionOpen));
    }
    Ok(true)
}
