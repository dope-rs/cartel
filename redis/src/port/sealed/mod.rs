use cartel_core::{
    frame::Buffer,
    queue,
    reply::{self, recv::groups},
};
use dope::core::driver::{route, schedule::ready};
use dope::core::executor::task::context::Context;
use dope::manifold::client::conn;
use o3::depot::{self, arena::slab::Vacancy, index::Initialized};

use crate::{
    Block, Port,
    port::{
        Input, Lane, Store,
        command::{Reject, Response, blocked_route},
        routes::{self, slot::Slot},
    },
};

pub(super) fn responses<'p, 's, 'd, const ID: u8>(
    port: &'p Port<'s, 'd, ID>,
    index: reply::raw::LaneIndex,
) -> Lane<'p, 's, 'd> {
    // SAFETY: the admitted route index belongs to this port's fixed reply-arena capacity.
    reply::raw::Arena::lane(unsafe { depot::raw::Proof::new((&port.responses, index)) })
}

pub(super) fn requests<'p, 's, 'd, const ID: u8>(
    port: &'p Port<'s, 'd, ID>,
    index: reply::raw::LaneIndex,
) -> queue::raw::Lane<'p, 'd, Buffer, ()> {
    // SAFETY: port construction bound the request queue to that same reply capacity.
    unsafe { queue::raw::Lane::from_index(&port.queue, index) }
}

pub(super) fn retired<'p, 'd, const ID: u8, N>(
    rows: &'p Store<'d, ID>,
    proof: conn::Retired<'d, route::KeyTag<ID>, N>,
) -> &'p routes::Conn<'d, ID> {
    let index = proof.connection().index().into_usize();
    // SAFETY: the native generation stayed attached to this port's initialized row until retirement.
    unsafe { entry(rows, index) }.state()
}

unsafe fn entry<'p, 'd, const ID: u8>(
    rows: &'p Store<'d, ID>,
    index: usize,
) -> super::Entry<'p, 'd, ID> {
    // SAFETY: the caller retained an index in this port's initialized route store.
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((rows, index)) }.into()
}

pub(super) mod failures;

pub(super) fn live<'d, const ID: u8>(
    conn: &routes::Conn<'d, ID>,
) -> Option<(routes::State, routes::Bound<'d, ID>)> {
    let phase = conn.phase.get();
    if matches!(phase, routes::State::Vacant) {
        return None;
    }
    // SAFETY: binding is initialized before the first live phase.
    Some((phase, unsafe { binding(conn) }))
}

unsafe fn binding<'d, const ID: u8>(conn: &routes::Conn<'d, ID>) -> routes::Bound<'d, ID> {
    // SAFETY: the caller observed this generation live and has not yielded the row.
    unsafe { conn.binding.get().assume_init() }
}

pub(super) fn pop<'p, 'd, const ID: u8>(
    routes: &'p routes::Routes<'d, ID>,
) -> Option<(Slot<'p, 'd, ID>, ready::Target<'d>)> {
    let (slot, ()) = routes.conns.queue::<0>().next()?;
    // SAFETY: only the current binding enters the queue, and close unlinks it before retirement.
    let route = unsafe { binding(slot.state()) };
    Some((
        Slot {
            slot,
            id: route.connection,
        },
        route.ready,
    ))
}

pub(super) fn shared<'i, 'app, 's, 'd, const ID: u8>(
    port: &'app Port<'s, 'd, ID>,
    input: Input<'i, 'd>,
    cx: &mut Context<'_, 'd>,
) -> Result<Response<'app, 's, 'd, conn::Id<'d, route::KeyTag<ID>>>, Reject<'i, 'd, ID>> {
    let wake = cx.waker();
    let (io, issue) = cx.driver().regions_mut();
    let ready = match groups::raw::Registration::try_new(&port.responses, issue) {
        Ok(ready) => ready,
        Err(Vacancy::IdentityExhausted) => return Err(Reject::exhausted(input)),
        Err(Vacancy::Full) => return Err(blocked_route(port, input, io)),
    };
    // SAFETY: port construction bound the request queue to the reply arena's full extent.
    let pair = unsafe { depot::raw::Proof::new((ready, port.queue.as_ref())) };
    let (lane, permit) = match groups::raw::Registration::select(pair) {
        Ok(Some(selected)) => selected,
        Ok(None) => return Err(blocked_route(port, input, io)),
        Err(cause) => return Err(Reject::Blocked(input, Block::Queue(cause))),
    };
    // SAFETY: only this port's bound shared generations enter its active reply ring.
    let row = unsafe { entry(&port.routes.conns, lane.index().get()) };
    let target = unsafe { binding(row.state()) };
    let reply = lane.register(io, [], (None, Some(wake.completion())));
    let alarm = queue::raw::Reservation::from(permit).push_first(io, input);
    row.clear::<0>();
    target.ready.wake();
    Ok(Response {
        token: target.connection,
        reply,
        alarm,
    })
}
