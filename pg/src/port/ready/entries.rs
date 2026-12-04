use crate::port::{
    Disposition, Orders,
    ready::{
        self, Policy,
        targets::{Generation, Registration, Sequence, Transaction},
    },
    sessions::{
        Shared,
        peers::{Kind, Lifecycle, Readiness, Ready, Slot, State, Status},
    },
};
use cartel_core::reply::order::Depth;
use dope::{
    core::{
        driver::{
            route::{self, KeyTag, table::conn::Capacity},
            schedule::ready::Target,
        },
        executor::task::{context::Context, wait},
    },
    manifold::client::conn,
};
use o3::{
    alloc,
    base::{cell::region, marker::ThreadBound, num::bounded},
    depot::{
        self, capacity,
        queue::{indexed::fifo::store, links},
    },
};
use std::{
    alloc::Layout,
    cell,
    marker::{self, PhantomData},
    mem::{needs_drop, size_of},
    num::NonZero,
    pin,
    ptr::{self, NonNull},
    slice,
};

pub(crate) struct Index<'d, const ID: u8, P: Policy> {
    pub(in crate::port) slots: NonNull<Slot<'d, ID>>,
    layout: Layout,
    pub(in crate::port) capacity: Capacity,
    pub(in crate::port) order: P::Order,
    pub(in crate::port) live: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    pub(in crate::port) blockers: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    thread: marker::PhantomData<ThreadBound>,
}

pub(crate) struct Remaining<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) core: &'a Shared<'d, ID, P>,
    pub(in crate::port) next: Option<(links::Index, <P::Order as ready::raw::Order>::Rank)>,
    pub(in crate::port) end: <P::Order as ready::raw::Order>::End,
}

impl<'a, 'd, const ID: u8, P: Policy> Iterator for Remaining<'a, 'd, ID, P> {
    type Item = Listed<'a, 'd, ID, P>;

    fn next(&mut self) -> Option<Self::Item> {
        let (index, rank) = self.next?;
        // SAFETY: this cursor is consumed within the same exclusive admission turn.
        use ready::raw::Order as _;
        self.next = unsafe { self.core.index.order.following(index, rank, &self.end) };
        let slot = unsafe { self.core.index.values().get_unchecked(index.get()) };
        Some(Listed {
            ready: Ready {
                slot,
                proof: marker::PhantomData,
            },
            index,
            rank,
        })
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(in crate::port) fn try_new(plan: ready::Plan<P>) -> Result<Self, alloc::Error> {
        use o3::alloc::raw::LayoutExt as _;
        use ready::raw::Order as _;
        let ptr = plan.allocation.try_allocate::<u8>()?;
        let count = plan.capacity.entries().get();
        let slots = ptr.cast::<Slot<'d, ID>>();
        // SAFETY: values start at offset zero, followed by this policy's admitted arrays.
        // Slot and schedule initialization do not exit early or re-enter the owner.
        for index in 0..count {
            unsafe { slots.add(index).write(Slot::new()) };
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

    pub(in crate::port) fn values(&self) -> &[Slot<'d, ID>] {
        unsafe { slice::from_raw_parts(self.slots.as_ptr(), self.capacity.entries().get()) }
    }

    pub(crate) fn count(&self) -> usize {
        self.live.get().into_usize()
    }

    pub(crate) fn all_ready(&self) -> bool {
        self.count() == self.capacity.entries().get()
    }

    pub(crate) fn blocking(&self) -> Option<NonZero<usize>> {
        NonZero::new(self.blockers.get().into_usize())
    }
}

impl<const ID: u8, P: Policy> Drop for Index<'_, ID, P> {
    fn drop(&mut self) {
        use o3::alloc::raw::LayoutExt as _;
        if needs_drop::<Slot<'_, ID>>() {
            let values =
                ptr::slice_from_raw_parts_mut(self.slots.as_ptr(), self.capacity.entries().get());
            unsafe { values.drop_in_place() };
        }
        // SAFETY: the sealed order contains only pointer/bitmap/hook metadata with no drop effect.
        unsafe { self.layout.deallocate(self.slots) };
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn index(&self) -> links::Index {
        self.index
    }

    fn remove_live(self) {
        // SAFETY: the matching generation just left Ready for the first time.
        let live = &self.core.index.live;
        live.set(unsafe { bounded::raw::U32::from_proven(live.get().get() - 1) });
    }

    pub(in crate::port) fn remove_tx<const FINAL: bool>(
        self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        epoch: Generation,
    ) {
        self.remove_live();
        if !FINAL {
            // SAFETY: Reserved and Held retain one counted blocker; Finalizing already consumed it.
            let blockers = &self.core.index.blockers;
            blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        }
        self.wake_tx(conn, epoch);
    }

    pub(in crate::port) fn remove_ready(self, id: conn::Id<'d, route::KeyTag<ID>>, state: State) {
        match state {
            State::Reserved(epoch) | State::Held(epoch) => {
                return self.remove_tx::<false>(id, epoch);
            }
            State::Finalizing(epoch) => {
                return self.remove_tx::<true>(id, epoch);
            }
            State::Shared | State::Draining => {}
        }
        self.remove_live();
        if matches!(state, State::Shared)
            && let Some(listed) = self.listed()
        {
            listed.remove(self.core);
        }
        self.core.wake_ready();
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Entry<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) core: &'a Shared<'d, ID, P>,
    pub(in crate::port) index: links::Index,
}

pub struct Listed<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) ready: Ready<'a, 'd, ID, Sequence>,
    pub(in crate::port) index: links::Index,
    pub(in crate::port) rank: <P::Order as ready::raw::Order>::Rank,
}
impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn from_source(
        source: depot::raw::Proof<(&'a Shared<'d, ID, P>, links::Index), capacity::Physical>,
    ) -> Self {
        let (core, index) = source.into_inner();
        Self { core, index }
    }

    pub(crate) fn slot(&self) -> &'a Slot<'d, ID> {
        // SAFETY: all entries come from checked lookup or this exact order's live cursor.
        unsafe { self.core.index.values().get_unchecked(self.index.get()) }
    }

    pub(in crate::port) fn listed(self) -> Option<Listed<'a, 'd, ID, P>> {
        use ready::raw::Order as _;
        let rank = unsafe { self.core.index.order.rank(self.index) }?;
        Some(Listed {
            ready: Ready {
                slot: self.slot(),
                proof: PhantomData,
            },
            index: self.index,
            rank,
        })
    }

    pub(in crate::port) fn insert(self, depth: usize) {
        use ready::raw::Order as _;
        // SAFETY: the successful slot transition admits this previously unlisted member.
        unsafe { self.core.index.order.insert(self.index, None, depth) };
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Listed<'a, 'd, ID, P> {
    pub(crate) fn slot(&self) -> &'a Slot<'d, ID> {
        self.ready.slot
    }

    pub(in crate::port) fn remove(self, core: &'a Shared<'d, ID, P>) -> Entry<'a, 'd, ID, P> {
        use ready::raw::Order as _;
        // SAFETY: this consuming witness carries the exact current member and its rank.
        unsafe { core.index.order.remove(self.index, self.rank) };
        Entry {
            core,
            index: self.index,
        }
    }
}

const _: () = {
    use crate::port::ready::{LeastLoad, RoundRobin};
    assert!(size_of::<Entry<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, LeastLoad>>() == 2 * size_of::<usize>());
};

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn lookup(core: &'a Shared<'d, ID, P>, index: usize) -> Option<Self> {
        core.index.values().get(index)?;
        // SAFETY: the route slot capacity excludes the compact sentinel.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        Some(Self { core, index })
    }
}
impl<'d, const ID: u8, P: ready::Policy> Entry<'_, 'd, ID, P> {
    pub(crate) fn set_receive(
        &mut self,
        recv: bool,
        orders: Orders<'_, 'd>,
        token: &region::Token<region::Identity<'d>>,
    ) {
        let slot = self.slot();
        use ready::raw::Order as _;
        let Some(Lifecycle::Ready {
            access,
            receiving: current,
        }) = slot.phase.get()
        else {
            return;
        };
        if current == recv {
            return;
        }
        slot.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: recv,
        }));
        let entry = Self {
            core: self.core,
            index: self.index,
        };
        if recv {
            if let Some(listed) = entry.listed() {
                listed.remove(self.core);
            }
            return;
        }
        if matches!(access, Kind::Shared) {
            entry.insert(if P::Order::RANKED {
                orders.depth(token).get() + slot.barriers()
            } else {
                0
            });
        }
        self.core.wake_ready();
    }

    pub(crate) fn reindex(&mut self, depth: Depth) {
        use ready::raw::Order as _;
        match self.slot().phase.get() {
            Some(Lifecycle::Ready {
                access: Kind::Shared,
                ..
            }) => {
                if P::Order::RANKED
                    && let Some(listed) = self.listed()
                {
                    let load = depth.get() + listed.slot().barriers();
                    // SAFETY: this witness retains the exact current member and rank.
                    unsafe {
                        self.core
                            .index
                            .order
                            .insert(listed.index, Some(listed.rank), load)
                    };
                }
            }
            Some(Lifecycle::Ready {
                access: Kind::Draining,
                ..
            }) => {
                let slot = self.slot();
                if depth.get() != 0 || !slot.is_settled() {
                    return;
                }
                // SAFETY: both private callers retain this exact Ready/Draining binding.
                let id = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().token };
                let entry = Self {
                    core: self.core,
                    index: self.index,
                };
                if let Some(wake) =
                    entry.close(id, &mut crate::Error::Closed, Disposition::Reconnect)
                {
                    wake.wake();
                }
            }
            _ => {}
        }
    }

    pub(crate) fn try_settle(&mut self, status: Status, depth: Depth) -> Option<Readiness> {
        use ready::raw::Order as _;
        let slot = self.slot();
        let (access, recv) = match slot.phase.get() {
            Some(Lifecycle::Ready {
                access,
                receiving: recv,
            }) => (slot.access_value(access), recv),
            Some(Lifecycle::Closing { .. }) => return Some(Readiness::Ready),
            None | Some(Lifecycle::Handshaking) => return None,
        };
        let next = slot.pending.get().get().checked_sub(1)?;
        // SAFETY: checked subtraction preserves the retained inclusive upper bound.
        slot.pending
            .set(unsafe { bounded::raw::U32::from_proven(next) });
        let epoch = match (access, status) {
            (State::Shared, _) => {
                self.reindex(depth);
                return Some(Readiness::Ready);
            }
            (State::Draining, _) => {
                self.reindex(depth);
                return Some(Readiness::Ready);
            }
            (State::Reserved(epoch), Status::Transaction) => {
                slot.set_access(Kind::Held);
                epoch
            }
            (State::Reserved(epoch) | State::Held(epoch), _) => epoch,
            (State::Finalizing(_), Status::Transaction) => {
                return Some(Readiness::Pending);
            }
            (State::Finalizing(epoch), Status::Idle) => {
                slot.set_access(Kind::Shared);
                if !recv {
                    Self {
                        core: self.core,
                        index: self.index,
                    }
                    .insert(if P::Order::RANKED {
                        depth.get() + slot.barriers()
                    } else {
                        0
                    });
                }
                epoch
            }
        };
        // SAFETY: only the retained Ready transaction branches reach this wake.
        let conn = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().token };
        self.wake_tx(conn, epoch);
        Some(Readiness::Ready)
    }
}

impl<'d, const ID: u8, P: ready::Policy> Entry<'_, 'd, ID, P> {
    pub(in crate::port) fn close(
        self,
        id: conn::Id<'d, KeyTag<ID>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) -> Option<Target<'d>> {
        let slot = self.slot();
        let bound = slot.current(id)?;
        let access = match slot.phase.get()? {
            Lifecycle::Closing { disposition: prior } => {
                if fate == Disposition::Permanent {
                    // SAFETY: this arm retains the same initialized Closing failure.
                    *cause = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
                    if prior == Disposition::Reconnect {
                        slot.phase
                            .set(Some(Lifecycle::Closing { disposition: fate }));
                    }
                }
                return Some(bound.ready);
            }
            Lifecycle::Handshaking => None,
            Lifecycle::Ready { access, .. } => Some(slot.access_value(access)),
        };
        slot.start_close(cause, fate);
        match access {
            Some(access) => self.remove_ready(id, access),
            None => self.core.wake_ready(),
        }
        Some(bound.ready)
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    fn tx_slot(self) -> store::Entry<'a, Transaction<'d, ID>, Registration<'d, ID>, 1, ()> {
        let core = self.core;
        let index = self.index.get();
        // SAFETY: this entry comes from core's ready index. Its FIFO initializes every
        // lane of the same fixed primary capacity and stays borrowed for the entry's lifetime.
        unsafe { depot::raw::Proof::new((&core.transactions.slots, index)) }.into()
    }

    pub(in crate::port) fn try_register(
        self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'a, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        let core = self.core;
        if !context.waker().belongs_to(core.transactions.driver) {
            return Err(wait::Error::Foreign);
        }
        let slot = self.tx_slot();
        slot.state().waiter.try_register(waiter, context)?;
        slot.state().target.set(Some(target));
        Ok(())
    }

    pub(in crate::port) fn wake_tx(self, conn: conn::Id<'d, KeyTag<ID>>, epoch: Generation) {
        let slot = self.tx_slot();
        let target = Transaction {
            conn,
            generation: epoch,
        };
        if slot.get::<0>() != Some(target) {
            slot.push::<0>(target);
        }
        self.core.wake_ready();
    }
}
