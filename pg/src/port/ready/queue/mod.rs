mod entry;
mod index;

pub(crate) use entry::Entry;
pub(crate) use index::Index;

use crate::port::{
    ready::{
        PickPolicy, Policy,
        targets::{Candidate, Sequence},
    },
    sessions::peers::{Kind, Ready, Slot},
};
use cartel_core::reply::order::Depth;
use o3::depot::queue::round::{self, Policy as _};
use std::marker;

type Peer<'a, 'd, const ID: u8, P> =
    round::Entry<'a, Slot<'d, ID>, <P as Policy>::Order, index::State<'d, ID, P>>;

fn rank<const ID: u8>(slot: &Slot<'_, ID>, depth: Depth) -> usize {
    depth.get() + slot.barriers()
}

pub struct Listed<'a, 'd, const ID: u8, P: Policy>(pub(super) Peer<'a, 'd, ID, P>);

impl<'a, 'd, const ID: u8, P: Policy> Listed<'a, 'd, ID, P> {
    pub(in crate::port) fn first(table: &'a Index<'d, ID, P>) -> Option<Self> {
        let rotate = matches!(
            table.state().mode.as_ref().first(),
            Some(mode) if mode.get() == PickPolicy::RoundRobin
        );
        table.table.pick(rotate).map(Self)
    }

    pub(in crate::port) fn reserve(self, ready: &Ready<'a, 'd, ID, Sequence>) {
        let count = &self.0.owner().state().blockers;
        ready.slot.set_access(Kind::Reserved, false);
        self.detach();
        count.set(count.get() + 1);
    }

    pub(in crate::port) fn detach(self) {
        self.0.remove();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: Policy> Candidate<'p, 'd, ID, P> for Listed<'p, 'd, ID, P> {
    type State = Sequence;

    fn ready(&self) -> Ready<'p, 'd, ID, Sequence> {
        Ready {
            slot: self.0.row(),
            proof: marker::PhantomData,
        }
    }

    fn remaining(self) -> impl Iterator<Item = Self> {
        self.0.remaining().map(Self)
    }

    fn publish(self, ready: Ready<'p, 'd, ID, Sequence>, depth: Depth) {
        if P::Order::RANKED {
            self.0.reweight(rank(ready.slot, depth));
        }
        ready.wake();
    }
}

const _: () = {
    use crate::port::ready::{LeastLoad, RoundRobin};
    assert!(size_of::<Entry<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, LeastLoad>>() == 2 * size_of::<usize>());
};
