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
    marker,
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

    pub(in crate::port) fn abort<const FINAL: bool>(
        self,
        conn: conn::Id<'d, KeyTag<ID>>,
        epoch: Generation,
        cause: &crate::Error,
    ) {
        let slot = self.slot();
        let Some((bound, Lifecycle::Ready { access, receiving: recv })) = slot.current(conn) else {
            return;
        };
        let access = slot.access_value(access);
        match (FINAL, access) {
            (true, State::Finalizing(current))
            | (false, State::Reserved(current) | State::Held(current))
                if current == epoch => {}
            _ => return,
        }
        self.close_bound(
            slot,
            conn,
            Some((access, recv)),
            cause,
            Disposition::Reconnect,
        );
        bound.ready.wake();
    }

    fn close_bound(
        self,
        slot: &Slot<'d, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        access: Option<(State, bool)>,
        cause: &crate::Error,
        fate: Disposition,
    ) {
        slot.start_close(cause, fate);
        if let Some((access, recv)) = access {
            // SAFETY: this generation has just left Ready and held one live count.
            let live = &self.core.index.live;
            live.set(unsafe { bounded::raw::U32::from_proven(live.get().get() - 1) });
            let epoch = match access {
                State::Reserved(epoch) | State::Held(epoch) => {
                    // SAFETY: these transaction roles retain one counted blocker.
                    let blockers = &self.core.index.blockers;
                    blockers.set(unsafe {
                        bounded::raw::U32::from_proven(blockers.get().get() - 1)
                    });
                    Some(epoch)
                }
                State::Finalizing(epoch) => Some(epoch),
                State::Shared if !recv => {
                    ready::raw::unlist(&self);
                    None
                }
                State::Shared | State::Draining => None,
            };
            if let Some(epoch) = epoch {
                self.wake_tx(conn, epoch);
                return;
            }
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

    pub(in crate::port) fn insert(self, depth: usize) {
        use ready::raw::Order as _;
        // SAFETY: the successful slot transition admits this previously unlisted member.
        unsafe { self.core.index.order.insert(self.index, None, depth) };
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
        slot.set_access(access, recv);
        if recv {
            if matches!(access, Kind::Shared) {
                ready::raw::unlist(self);
            }
            return;
        }
        if matches!(access, Kind::Shared) {
            self.insert(if P::Order::RANKED {
                orders.depth(token).get() + slot.barriers()
            } else {
                0
            });
        }
        self.core.wake_ready();
    }

    pub(crate) fn reindex(&mut self, depth: Depth) {
        let slot = self.slot();
        if let Some(Lifecycle::Ready { access, receiving: recv }) = slot.phase.get() {
            self.update_depth(slot, access, recv, depth);
        }
    }

    fn update_depth(&self, slot: &Slot<'d, ID>, access: Kind, recv: bool, depth: Depth) {
        match access {
            Kind::Shared if !recv => ready::raw::reweight(self, slot, depth),
            Kind::Draining if depth.get() == 0 && slot.is_settled() => {
                // SAFETY: this unchanged Ready/Draining slot owns the initialized binding.
                let bound = unsafe { slot.bound.get().assume_init() };
                self.close_bound(
                    slot,
                    bound.token,
                    Some((State::Draining, recv)),
                    &crate::Error::Closed,
                    Disposition::Reconnect,
                );
                bound.ready.wake();
            }
            _ => {}
        }
    }

    pub(crate) fn try_settle(&mut self, status: Status, depth: Depth) -> Option<Readiness> {
        use ready::raw::Order as _;
        let slot = self.slot();
        let (kind, recv) = match slot.phase.get() {
            Some(Lifecycle::Ready {
                access,
                receiving: recv,
            }) => (access, recv),
            Some(Lifecycle::Closing { .. }) => return Some(Readiness::Ready),
            None | Some(Lifecycle::Handshaking) => return None,
        };
        let next = slot.pending.get().get().checked_sub(1)?;
        // SAFETY: checked subtraction preserves the retained inclusive upper bound.
        slot.pending
            .set(unsafe { bounded::raw::U32::from_proven(next) });
        let epoch = match (slot.access_value(kind), status) {
            (State::Shared | State::Draining, _) => {
                self.update_depth(slot, kind, recv, depth);
                return Some(Readiness::Ready);
            }
            (State::Reserved(epoch), Status::Transaction) => {
                slot.set_access(Kind::Held, recv);
                epoch
            }
            (State::Reserved(epoch) | State::Held(epoch), _) => epoch,
            (State::Finalizing(_), Status::Transaction) => {
                return Some(Readiness::Pending);
            }
            (State::Finalizing(epoch), Status::Idle) => {
                slot.set_access(Kind::Shared, recv);
                if !recv {
                    self.insert(if P::Order::RANKED {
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
        let (bound, phase) = slot.current(id)?;
        let access = match phase {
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
            Lifecycle::Ready { access, receiving: recv } => Some((slot.access_value(access), recv)),
        };
        self.close_bound(slot, id, access, cause, fate);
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
