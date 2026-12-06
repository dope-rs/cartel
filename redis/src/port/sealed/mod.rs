use cartel_core::{
    frame::Buffer,
    queue,
    reply::{self, order::Cutoff},
};
use dope::{core::driver::route, manifold::client::conn};
use o3::{
    base::cell::region,
    depot::{self, capacity::Physical, index::Initialized, queue::indexed::fifo::store},
};

use crate::{
    Port,
    port::{Lane, routes},
};

pub(super) fn responses<'p, 's, 'd, const ID: u8>(
    port: &'p Port<'s, 'd, ID>,
    index: reply::raw::LaneIndex,
) -> Lane<'p, 's, 'd> {
    // SAFETY: activation bound this connection slot to this port's reply arena.
    let physical = unsafe { depot::raw::Proof::<_, Physical>::new((&port.responses, index)) };
    reply::raw::Arena::lane(physical)
}

pub(super) fn requests<'p, 's, 'd, const ID: u8>(
    port: &'p Port<'s, 'd, ID>,
    index: reply::raw::LaneIndex,
) -> queue::raw::Lane<'p, 'd, Buffer, ()> {
    // SAFETY: port construction bound the request queue to that same reply capacity.
    unsafe { queue::raw::Lane::from_index(&port.queue, index) }
}

pub(super) fn frontier<'d, const ID: u8>(
    port: &Port<'_, 'd, ID>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    cutoff: Cutoff,
    region: &region::Token<region::Identity<'d>>,
) -> Cutoff {
    let lane = responses(port, reply::raw::LaneIndex::from_conn(id.lane()));
    // SAFETY: the parser kept this exact port from cutoff observation through receive.
    if unsafe { lane.contains(cutoff, region) } {
        cutoff
    } else {
        Cutoff::EMPTY
    }
}

pub(super) fn retired<'p, 'd, const ID: u8, N>(
    rows: &'p store::Store<conn::Id<'d, route::KeyTag<ID>>, routes::Conn<'d, ID>, 2, ()>,
    proof: conn::Retired<'d, route::KeyTag<ID>, N>,
) -> &'p routes::Conn<'d, ID> {
    let index = proof.connection().index().into_usize();
    // SAFETY: the native generation stayed attached to this port's initialized row until retirement.
    let live: depot::raw::Proof<_, Initialized<()>> =
        unsafe { depot::raw::Proof::new((rows, index)) };
    live.into().state()
}

pub(super) mod failures;

pub(super) fn live<'d, const ID: u8>(
    conn: &routes::Conn<'d, ID>,
) -> Option<(routes::State, routes::Bound<'d, ID>)> {
    let phase = conn.phase.get();
    if matches!(phase, routes::State::Vacant) {
        return None;
    }
    // SAFETY: binding is initialized before the first live phase and stays fixed until
    // native retirement clears it. No reference into the slot survives this read.
    Some((phase, unsafe { conn.binding.get().assume_init() }))
}
