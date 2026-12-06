use std::{mem, ops};

use dope::core::driver::{route, schedule::ready};
use dope::manifold::client::conn;
use o3::depot::queue::indexed::fifo::store;

use crate::{
    Port, client,
    port::{
        Link, publish,
        routes::{Closing, Conn, State},
        sealed,
    },
    protocol::parser::frame,
    value::Event,
};
use cartel_core::reply::{self, order::Cutoff, usage::Counted};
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
    pub(crate) fn frontier(&self) -> [Cutoff; 2] {
        self.frontier.get()
    }

    pub(crate) fn advance(&self, finality: bool) {
        let next = if finality {
            Cutoff::EMPTY
        } else {
            self.frontier()[1]
        };
        self.frontier.set([next; 2]);
    }

    pub(crate) fn isolate(&self) {
        self.phase.set(State::Session);
    }

    pub(crate) fn pending(&self) {
        match self.phase.get() {
            State::Exclusive => self.phase.set(State::Pending),
            State::Pending => self.phase.set(State::Session),
            _ => {}
        }
    }

    pub(crate) fn settle(&self, dirty: bool) {
        if matches!(self.live(), Some((State::Pending, _))) {
            self.phase.set(if dirty {
                State::Session
            } else {
                State::Exclusive
            });
        }
    }

    pub(super) fn live(&self) -> Option<(State, ready::Target<'d>)> {
        let (phase, bound) = sealed::live(self)?;
        (bound.connection == self.id).then_some((phase, bound.ready))
    }

    pub(in crate::port) fn acquire(&self) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        let (State::Shared, _) = self.live()? else {
            return None;
        };
        self.phase.set(State::Exclusive);
        Some(self.id)
    }

    pub(crate) fn release(&self, port: &Port<'_, 'd, ID>) {
        let Some((phase, ready)) = self.live() else {
            return;
        };
        match phase {
            State::Exclusive => {
                self.phase.set(State::Shared);
                self.schedule::<1>();
            }
            State::Pending | State::Session => {
                port.routes.close_active(self, Closing::Cancel, ready);
            }
            _ => return,
        }
        port.activity.wake_all();
    }

    pub(in crate::port) fn withdraw<'s>(
        &self,
        reps: reply::raw::Lane<
            '_,
            'd,
            Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
            Counted,
            client::Failure,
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

impl<'d, const ID: u8> Slot<'_, 'd, ID> {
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
        let reqs = sealed::requests(state, reps.index());
        match publish(&conn, reps.depth(region), reqs, region) {
            Link::Unchanged => {
                deferred.get_or_insert(token);
                conn.schedule::<1>();
            }
            Link::Added => {}
        }
    }
}
