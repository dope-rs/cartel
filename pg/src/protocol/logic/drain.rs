use crate::{
    port::{
        Instance, Port, ready,
        replies::{self, Kind, groups},
        sessions::peers::{Readiness, Status},
    },
    protocol::{
        self,
        logic::{State, state},
    },
};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::client::{conn, session::response::work},
};

pub(super) fn try_settle<'life, 'd: 'life, const ADMITTED: bool, I: Instance, const ID: u8>(
    port: &'life Port<'d, I, ID>,
    conn: conn::Id<'d, KeyTag<ID>>,
    entry: Option<ready::raw::Entry<'_, 'd, ID, I::Policy>>,
    state: &mut State<'_, 'd, I, ID>,
    driver: &mut driver::Local<'d>,
    status: Status,
    work: &mut impl work::Admission,
) -> Result<bool, crate::Error> {
    use state::Progress::{Complete, Missing, Running, Skipping, Unknown};

    let entry = entry.ok_or(crate::Error::Protocol(protocol::Reason::ReadyUnknown))?;
    let batch = state.batch;
    let regions = driver.regions_mut();
    let mut lane = replies::Lane::new(port, conn, entry, &mut regions.0);
    let orders = lane.lane;
    let depth = match state.progress {
        progress @ (Complete | Missing) => {
            if !ADMITTED && work.admit().is_pending() {
                return Ok(false);
            }
            let selected = lane.ordered();
            if matches!(progress, Complete) {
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
        Skipping | Unknown => {
            let mut admitted = ADMITTED;
            loop {
                let selected = lane.ordered();
                let Some(tag) = replies::Tag::current(selected.tag(), batch)? else {
                    break None;
                };
                let fault = if matches!(state.progress, Unknown) {
                    Some(
                        groups::raw::Collector::diagnostic(tag)
                            .ok_or(crate::Error::Protocol(protocol::Reason::GroupReply))?,
                    )
                } else {
                    None
                };
                if !admitted && work.admit().is_pending() {
                    return Ok(false);
                }
                admitted = false;
                let server = fault.and_then(|(group, position)| {
                    state.progress = Skipping;
                    regions.1.borrow_mut(group).resolve(position)
                });
                if matches!(tag.kind(), Kind::Sync(_)) {
                    break Some(replies::Tag::complete(selected, orders));
                }
                let depth = if let Some(cause) = server {
                    replies::Tag::fail(selected, orders, &cause)
                } else {
                    replies::Tag::fail(selected, orders, &crate::Error::Skipped)
                };
                lane.failed(depth);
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
