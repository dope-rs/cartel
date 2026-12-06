use crate::port::{
    Disposition, Orders,
    ready::{
        self, Policy,
        targets::{Generation, Registration, Sequence, Transaction},
    },
    sessions::{
        Shared,
        peers::{Kind, Lifecycle, Readiness, Slot, State, Status},
    },
};
use crate::protocol::Reason;
use cartel_core::reply::order::Depth;
use dope::{
    core::{
        driver::{route::KeyTag, schedule::ready::Target},
        executor::task::{context::Context, wait},
    },
    manifold::client::conn,
};
use o3::{
    base::{cell::region, num::bounded},
    depot::{
        self,
        queue::{indexed::fifo::store, links},
    },
};
use std::pin;

#[derive(Clone, Copy)]
pub(crate) struct Entry<'a, 'd, const ID: u8, P: Policy> {
    pub(super) core: &'a Shared<'d, ID, P>,
    pub(super) index: links::Index,
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn lookup(core: &'a Shared<'d, ID, P>, index: links::Index) -> Option<Self> {
        core.index.values().get(index.get())?;
        Some(Self { core, index })
    }

    pub(crate) fn try_ready(
        core: &'a Shared<'d, ID, P>,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Self, Reason> {
        let entry = Self::lookup(core, id.index().into()).ok_or(Reason::PrepareReady)?;
        let slot = entry.slot();
        if !matches!(slot.current(id), Some((_, Lifecycle::Handshaking))) {
            return Err(Reason::PrepareReady);
        }
        // SAFETY: Handshaking has no value borrower. Initialize the shared sequence before Ready.
        unsafe { (*slot.value.get()).sequence = Sequence::INITIAL };
        slot.set_access(Kind::Shared, false);
        entry.insert(0);
        // SAFETY: this fixed-capacity slot has just become live for the first time in this generation.
        let live = &core.index.live;
        live.set(unsafe { bounded::raw::U32::from_proven(live.get().get() + 1) });
        core.wake_ready();
        if core.index.all_ready() {
            core.signals.clear_open();
        }
        Ok(entry)
    }

    pub(crate) fn slot(&self) -> &'a Slot<'d, ID> {
        // SAFETY: lookup admits this index in exactly this retained shared owner.
        unsafe { self.core.index.values().get_unchecked(self.index.get()) }
    }

    fn insert(self, depth: usize) {
        use ready::raw::Order as _;
        // SAFETY: only a previously unlisted member is inserted with no prior rank.
        unsafe { self.core.index.order.insert(self.index, None, depth) };
    }

    fn unlist(self) {
        use ready::raw::Order as _;
        let order = &self.core.index.order;
        // SAFETY: this admitted member retains its current table through removal.
        if let Some(rank) = unsafe { order.rank(self.index) } {
            unsafe { order.remove(self.index, rank) };
        }
    }

    fn reweight(self, slot: &Slot<'d, ID>, depth: Depth) {
        use ready::raw::Order as _;
        let order = &self.core.index.order;
        if P::Order::RANKED
            && let Some(rank) = unsafe { order.rank(self.index) }
        {
            // SAFETY: reindex this same member with the rank just read from its own table.
            unsafe { order.insert(self.index, Some(rank), depth.get() + slot.barriers()) };
        }
    }

    fn tx_slot(self) -> store::Entry<'a, Transaction<'d, ID>, Registration<'d, ID>, 1, ()> {
        // SAFETY: both planes have this same fixed primary capacity for the entire borrow.
        unsafe { depot::raw::Proof::new((&self.core.transactions.slots, self.index.get())) }.into()
    }

    pub(in crate::port) fn abort<const FINAL: bool>(
        self,
        conn: conn::Id<'d, KeyTag<ID>>,
        epoch: Generation,
        cause: &crate::Error,
    ) {
        let slot = self.slot();
        let Some((
            bound,
            Lifecycle::Ready {
                access,
                receiving: recv,
            },
        )) = slot.current(conn)
        else {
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
                    blockers
                        .set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
                    Some(epoch)
                }
                State::Finalizing(epoch) => Some(epoch),
                State::Shared if !recv => {
                    self.unlist();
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
                self.unlist();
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
        if let Some(Lifecycle::Ready {
            access,
            receiving: recv,
        }) = slot.phase.get()
        {
            self.update_depth(slot, access, recv, depth);
        }
    }

    fn update_depth(&self, slot: &Slot<'d, ID>, access: Kind, recv: bool, depth: Depth) {
        match access {
            Kind::Shared if !recv => self.reweight(slot, depth),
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
            Lifecycle::Ready {
                access,
                receiving: recv,
            } => Some((slot.access_value(access), recv)),
        };
        self.close_bound(slot, id, access, cause, fate);
        Some(bound.ready)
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
