use std::{mem, ops};

use dope::{core::driver::route, manifold::client::conn};
use o3::depot::queue::indexed::fifo::store;

use crate::{
    Port, client,
    port::{Link, publish, routes::Conn},
    protocol::parser::frame,
    value::Event,
};
use cartel_core::reply::{self, usage::Counted};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

pub(crate) struct Slot<'a, 'd, const ID: u8>(
    pub(super) store::Entry<'a, conn::Id<'d, route::KeyTag<ID>>, Conn<'d, ID>, 2, ()>,
);

pub(crate) struct Bound<'a, 'd, const ID: u8> {
    pub(super) slot: Slot<'a, 'd, ID>,
    pub(super) id: conn::Id<'d, route::KeyTag<ID>>,
}

impl<'d, const ID: u8> Bound<'_, 'd, ID> {
    pub(in crate::port) fn withdraw<'s>(
        &self,
        reps: reply::raw::Lane<
            '_,
            'd,
            Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
            Counted,
            client::Failure<'d>,
            (),
            true,
            0,
        >,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.unlink::<0>(self.id);
        self.unlink::<1>(self.id);
        reps.deactivate(region);
    }

    pub(crate) const fn connection(&self) -> conn::Id<'d, route::KeyTag<ID>> {
        self.id
    }

    pub(in crate::port) fn schedule<const P: usize>(&self) {
        if self.slot.0.get::<P>() != Some(self.id) {
            self.slot.0.push::<P>(self.id);
        }
    }
}

impl<'a, 'd, const ID: u8> ops::Deref for Bound<'a, 'd, ID> {
    type Target = Slot<'a, 'd, ID>;

    fn deref(&self) -> &Self::Target {
        &self.slot
    }
}

impl<'a, 'd, const ID: u8> Slot<'a, 'd, ID> {
    pub(in crate::port) fn unlink<const P: usize>(&self, target: conn::Id<'d, route::KeyTag<ID>>) {
        if self.0.get::<P>() == Some(target) {
            self.0.clear::<P>();
        }
    }
}

impl<'d, const ID: u8> ops::Deref for Slot<'_, 'd, ID> {
    type Target = Conn<'d, ID>;

    fn deref(&self) -> &Self::Target {
        self.0.state()
    }
}

const _: () = {
    assert!(mem::size_of::<Slot<'_, '_, 0>>() == 16);
    assert!(mem::size_of::<Option<Slot<'_, '_, 0>>>() == 16);
};

pub(in crate::port) fn refresh<'s, 'd, const ID: u8>(
    state: &Port<'s, 'd, ID>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let mut deferred = None;
    while state.routes.front::<1>() != deferred {
        let Some(conn) = state.routes.pop::<1>() else {
            return;
        };
        let token = conn.connection();
        if !matches!(conn.target::<false>(), Some((id, _)) if id == token) {
            continue;
        }
        let reps = state.lane(token);
        let reqs = state.request_lane(token);
        match publish(&conn, reps.depth(region), reqs, region) {
            Link::Unchanged => {
                deferred.get_or_insert(token);
                conn.schedule::<1>();
            }
            Link::Added => {}
        }
    }
}
