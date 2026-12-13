use cartel_core::queue;
use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};
use dope_fiber::task::context::Context;
use o3::depot::arena::slab::Vacancy;

use crate::{
    Block, Port,
    port::{
        Input,
        command::{Reject, Response, route_block},
        routes::{self, slot::Slot},
    },
};

pub(super) mod failures;

pub(super) fn pop<'p, 'd, const ID: u8>(
    routes: &'p routes::Routes<'d, ID>,
) -> Option<(Slot<'p, 'd, ID>, ready::Target<'d>)> {
    let (key, conn) = routes.conns.pop_before(().into(), None)?;
    let Some((id, target)) = conn.binding.current() else {
        unreachable!("binding")
    };
    Some((Slot { key, conn, id }, target))
}

pub(super) fn shared<'i, 'app, 's, 'd, const ID: u8>(
    port: &'app Port<'s, 'd, ID>,
    input: Input<'i, 'd>,
    cx: &mut Context<'_, 'd>,
) -> Result<Response<'app, 's, 'd, conn::Id<'d, route::KeyTag<ID>>, ID>, Reject<'i, 'd, ID>> {
    let wake = cx.waker();
    let (io, issue) = cx.driver().regions_mut();
    let ready = match port.responses.try_ready(issue) {
        Ok(ready) => ready,
        Err(Vacancy::NoIdentity) => return Err(Reject::exhausted(input)),
        Err(Vacancy::Full) => return Err(route_block(port, input, io)),
    };
    let (lane, permit) = match ready.select(&port.queue) {
        Ok(Some(selected)) => selected,
        Ok(None) => return Err(route_block(port, input, io)),
        Err(cause) => return Err(Reject::Blocked(input, Block::Queue(cause))),
    };
    let key = lane.key();
    let Some((token, target)) = port.routes.conns.get(key).binding.current() else {
        unreachable!("binding")
    };
    let reply = lane.register(io, [], (None, Some(wake.completion())));
    let alarm = queue::Reservation::from(permit).push_first(io, input);
    port.routes.conns.remove(key);
    target.wake();
    Ok(Response {
        token,
        reply,
        alarm,
    })
}
