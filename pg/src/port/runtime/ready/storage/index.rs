use std::{
    alloc::Layout,
    cell, marker, mem,
    num::NonZero,
    ptr::{self, NonNull},
    slice,
};

use dope::core::driver::route;
use dope::manifold::client::conn;
use o3::base::num::bounded;
use o3::{alloc::Error, base::marker::ThreadBound, depot, depot::queue::links};

use crate::{
    port::pool::{access, slot},
    protocol::{
        self,
        runtime::{
            Shared,
            ready::{plan, storage},
        },
    },
};

use o3::alloc::raw::LayoutExt as _;
use storage::{Order, Policy};

pub(in crate::port::runtime) struct Index<'d, const ID: u8, P: Policy> {
    slots: NonNull<slot::Slot<'d, ID>>,
    layout: Layout,
    capacity: route::table::conn::Capacity,
    pub(super) order: P::Order,
    live: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    pub(super) blockers: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    thread: marker::PhantomData<ThreadBound>,
}

pub(crate) struct Remaining<'a, 'd, const ID: u8, P: Policy> {
    pub(super) core: &'a Shared<'d, ID, P>,
    pub(super) next: Option<(links::Index, <P::Order as Order>::Rank)>,
    pub(super) end: <P::Order as Order>::End,
}

impl<'a, 'd, const ID: u8, P: Policy> Iterator for Remaining<'a, 'd, ID, P> {
    type Item = storage::Listed<'a, 'd, ID, P>;

    fn next(&mut self) -> Option<Self::Item> {
        let (index, rank) = self.next?;
        // SAFETY: this cursor is consumed within the same exclusive admission turn.
        self.next = unsafe { self.core.index.order.following(index, rank, &self.end) };
        let slot = unsafe { self.core.index.values().get_unchecked(index.get()) };
        Some(storage::Listed {
            ready: slot::Ready {
                slot,
                proof: marker::PhantomData,
            },
            index,
            rank,
        })
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(in crate::port::runtime) fn try_new(plan: plan::Plan<P>) -> Result<Self, Error> {
        let ptr = plan.allocation.try_allocate::<u8>()?;
        let count = plan.capacity.entries().get();
        let slots = ptr.cast::<slot::Slot<'d, ID>>();
        // SAFETY: values start at offset zero, followed by this policy's admitted arrays.
        // Slot and schedule initialization do not exit early or re-enter the owner.
        for index in 0..count {
            unsafe { slots.add(index).write(slot::Slot::new()) };
        }
        let order = unsafe { P::Order::install(ptr, count, plan.offsets) };
        Ok(Self {
            slots,
            layout: plan.allocation,
            capacity: plan.capacity,
            order,
            live: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            blockers: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            thread: marker::PhantomData,
        })
    }

    pub(super) fn values(&self) -> &[slot::Slot<'d, ID>] {
        unsafe { slice::from_raw_parts(self.slots.as_ptr(), self.capacity.entries().get()) }
    }
}

impl<const ID: u8, P: Policy> Drop for Index<'_, ID, P> {
    fn drop(&mut self) {
        if mem::needs_drop::<slot::Slot<'_, ID>>() {
            let values =
                ptr::slice_from_raw_parts_mut(self.slots.as_ptr(), self.capacity.entries().get());
            unsafe { values.drop_in_place() };
        }
        // The sealed order contains only pointer/bitmap/hook metadata with no drop effect.
        unsafe { self.layout.deallocate(self.slots) };
    }
}

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(in crate::port::runtime) fn entry(
        &self,
        index: usize,
    ) -> Option<storage::Entry<'_, 'd, ID, P>> {
        self.index.values().get(index)?;
        // SAFETY: the route slot capacity excludes the compact sentinel.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        Some(storage::Entry { core: self, index })
    }

    pub(crate) fn pick(&self) -> Option<storage::Listed<'_, 'd, ID, P>> {
        let (index, rank) = self.index.order.pick()?;
        let slot = unsafe { self.index.values().get_unchecked(index.get()) };
        Some(storage::Listed {
            ready: slot::Ready {
                slot,
                proof: marker::PhantomData,
            },
            index,
            rank,
        })
    }

    pub(crate) fn try_ready(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Result<storage::Entry<'_, 'd, ID, P>, protocol::Reason> {
        let entry = self
            .entry(id.index().into_usize())
            .ok_or(protocol::Reason::PrepareReady)?;
        entry.slot().try_ready(id)?;
        entry.insert(0);
        // SAFETY: only Handshaking -> Ready succeeds above. That uncounted
        // resident makes live strictly smaller than this fixed connection domain.
        self.index
            .live
            .set(unsafe { bounded::raw::U32::from_proven(self.index.live.get().get() + 1) });
        self.wake_ready();
        if self.all_ready() {
            self.signals.clear_open();
        }
        Ok(entry)
    }

    pub(crate) fn count(&self) -> usize {
        self.index.live.get().into_usize()
    }

    pub(crate) fn all_ready(&self) -> bool {
        self.count() == self.index.capacity.entries().get()
    }

    pub(crate) fn blocking(&self) -> Option<NonZero<usize>> {
        NonZero::new(self.index.blockers.get().into_usize())
    }
}

impl<'a, 'd, const ID: u8, P: Policy> storage::Entry<'a, 'd, ID, P> {
    pub(in crate::port::runtime) fn location(self) -> (&'a Shared<'d, ID, P>, usize) {
        (self.core, self.index.get())
    }

    fn remove_live(self) {
        // SAFETY: the matching generation just left Ready for the first time.
        let live = &self.core.index.live;
        live.set(unsafe { bounded::raw::U32::from_proven(live.get().get() - 1) });
    }

    pub(super) fn remove_transaction<const FINAL: bool>(
        self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        generation: access::Generation,
    ) {
        self.remove_live();
        if !FINAL {
            // SAFETY: Reserved and Held retain one counted blocker; Finalizing already consumed it.
            let blockers = &self.core.index.blockers;
            blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        }
        self.wake_tx(conn, generation);
    }

    pub(super) fn remove_ready(self, id: conn::Id<'d, route::KeyTag<ID>>, state: access::State) {
        match state {
            access::State::Reserved(generation) | access::State::Held(generation) => {
                return self.remove_transaction::<false>(id, generation);
            }
            access::State::Finalizing(generation) => {
                return self.remove_transaction::<true>(id, generation);
            }
            access::State::Shared | access::State::Draining => {}
        }
        self.remove_live();
        if matches!(state, access::State::Shared)
            && let Some(listed) = self.listed()
        {
            listed.remove(self.core);
        }
        self.core.wake_ready();
    }
}
