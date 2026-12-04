use crate::{
    api::{self, task::lease, traits::Sealed},
    port::{
        Instance, Port,
        ready::{
            self,
            entries::{Entry, Listed, Remaining},
        },
        sessions::peers::{Kind, Lifecycle, Ready},
    },
};
use cartel_core::reply::order;
use dope::{
    core::{
        driver::{
            self,
            route::{KeyTag, table::conn::Capacity},
            schedule::app,
        },
        executor::task::wait,
    },
    manifold::client::conn,
};
use o3::{alloc, depot::queue::indexed::fifo::store};
use std::{cell, iter, marker::PhantomData, num};

pub trait Candidate<'p, 'd: 'p, const ID: u8, P: ready::Policy>: Sized {
    type State;
    fn ready(&self) -> &Ready<'p, 'd, ID, Self::State>;
    fn remaining<I: Instance<Policy = P>>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self>;
    fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth);
}

pub trait Route<'d, const ID: u8>: Sealed + Copy {
    type Selected<'p, P: ready::Policy + 'p>: Candidate<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned: Route<'d, ID> + lease::Target<'d, ID>;
    const POOLED: bool;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>>;
    fn pin(self, selected: conn::Id<'d, KeyTag<ID>>) -> Self::Pinned;
}
impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Candidate<'p, 'd, ID, P>
    for Listed<'p, 'd, ID, P>
{
    type State = Sequence;
    fn ready(&self) -> &Ready<'p, 'd, ID, Sequence> {
        &self.ready
    }

    fn remaining<I: Instance<Policy = P>>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self> {
        use ready::raw::Order as _;
        let core = &port.shared;
        // SAFETY: this consuming first rejection retains the same original membership and rank.
        let (next, end) = unsafe { core.index.order.remaining(self.index, self.rank) };
        Remaining { core, next, end }
    }

    fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth) {
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = self;
        if P::Order::RANKED {
            let load = depth.get() + ready.slot.barriers();
            unsafe { port.shared.index.order.insert(index, Some(rank), load) };
        }
        ready.wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Candidate<'p, 'd, ID, P>
    for Ready<'p, 'd, ID, Generation>
{
    type State = Generation;
    fn ready(&self) -> &Self {
        self
    }
    fn remaining<I: Instance<Policy = P>>(
        self,
        _: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self> {
        iter::empty()
    }
    fn publish<I: Instance<Policy = P>>(self, _: &Port<'d, I, ID>, _: order::Depth) {
        self.wake();
    }
}

impl<'d, const ID: u8> Route<'d, ID> for api::Pooled {
    type Selected<'p, P: ready::Policy + 'p>
        = Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = conn::Id<'d, KeyTag<ID>>;
    const POOLED: bool = true;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        Ok(port.shared.pick())
    }
    fn pin(self, selected: Self::Pinned) -> Self::Pinned {
        selected
    }
}

impl<'d, const ID: u8> Route<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    type Selected<'p, P: ready::Policy + 'p>
        = Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        let core = &port.shared;
        use ready::raw::Order as _;
        let error = api::Target::new(self);
        let entry = Entry::lookup(core, self.index().into_usize()).ok_or(error)?;
        let slot = entry.slot();
        let (bound, phase) = slot.snapshot().ok_or(error)?;
        if bound.token != self {
            return Err(error);
        }
        match phase {
            Lifecycle::Ready {
                access: Kind::Shared,
                receiving: recv,
            } => {
                if recv {
                    return Ok(None);
                }
                let Some(rank) = (unsafe { core.index.order.rank(entry.index) }) else {
                    return Ok(None);
                };
                Ok(Some(Listed {
                    ready: Ready {
                        slot,
                        proof: PhantomData,
                    },
                    index: entry.index,
                    rank,
                }))
            }
            _ => Err(error),
        }
    }
    fn pin(self, _: Self) -> Self {
        self
    }
}

impl<'d, const ID: u8> Route<'d, ID> for Transaction<'d, ID> {
    type Selected<'p, P: ready::Policy + 'p>
        = Ready<'p, 'd, ID, Generation>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        let core = &port.shared;
        let error = api::Target::from(self);
        let entry = Entry::lookup(core, self.conn.index().into_usize()).ok_or(error)?;
        let slot = entry.slot();
        let (bound, phase) = slot.snapshot().ok_or(error)?;
        if bound.token != self.conn {
            return Err(error);
        }
        match phase {
            Lifecycle::Ready {
                access: Kind::Held,
                receiving: recv,
            } => {
                let current = unsafe { (*slot.value.get()).generation };
                if current != self.generation {
                    return Err(error);
                }
                if recv {
                    return Ok(None);
                }
                Ok(Some(Ready {
                    slot,
                    proof: PhantomData,
                }))
            }
            _ => Err(error),
        }
    }
    fn pin(self, _: conn::Id<'d, KeyTag<ID>>) -> Self {
        self
    }
}
pub(in crate::port) struct Table<'d, const ID: u8> {
    pub(in crate::port) slots: store::Store<Transaction<'d, ID>, Registration<'d, ID>, 1, ()>,
    pub(in crate::port) driver: driver::Reference<'d>,
}

#[derive(Default)]
pub(in crate::port) struct Registration<'d, const ID: u8> {
    pub(in crate::port) target: cell::Cell<Option<Transaction<'d, ID>>>,
    pub(in crate::port) waiter: wait::Slot<'d>,
}

impl<'d, const ID: u8> Table<'d, ID> {
    pub(in crate::port) fn try_new(
        driver: driver::Reference<'d>,
        slots: Capacity,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: store::Store::try_new(slots.entries().get())?,
            driver,
        })
    }

    pub(in crate::port) fn wake_all(&self) {
        for slot in self.slots.iter() {
            if let Some(target) = slot.state().target.get()
                && slot.get::<0>() != Some(target)
            {
                slot.push::<0>(target);
            }
        }
    }

    pub(in crate::port) fn flush(&self, work: app::Work<'_, 'd>) {
        let Some((slot, target)) = self.slots.queue::<0>().next() else {
            return;
        };
        let state = slot.state();
        if state.target.get() != Some(target) {
            return;
        }
        match state.waiter.wake_one(work) {
            wait::WakeStatus::Complete => state.target.set(None),
            wait::WakeStatus::Pending => slot.push::<0>(target),
        }
    }

    pub(in crate::port) fn is_pending(&self) -> bool {
        !self.slots.queue::<0>().is_empty()
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Sequence(pub(in crate::port) u64);

impl Sequence {
    pub(crate) const INITIAL: Self = Self(0);

    pub(in crate::port) const fn next(self) -> Option<Generation> {
        match num::NonZero::<u64>::new(self.0.wrapping_add(1)) {
            Some(next) => Some(Generation(next)),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Generation(pub(in crate::port) num::NonZero<u64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transaction<'d, const ID: u8> {
    pub(crate) conn: conn::Id<'d, KeyTag<ID>>,
    pub(crate) generation: Generation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Finalizing<'d, const ID: u8>(pub(crate) Transaction<'d, ID>);
