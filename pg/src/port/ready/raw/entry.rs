use crate::port::{
    Disposition, Orders, Row,
    ready::{
        self, Policy,
        targets::{Sequence, Transaction},
    },
    sessions::{
        Shared,
        peers::{Kind, Lifecycle, Readiness, Slot, Status},
    },
};
use crate::protocol::Reason;
use cartel_core::reply::order::Depth;
use dope::{
    core::{
        driver::route::KeyTag,
        executor::task::{context::Context, wait},
    },
    manifold::client::conn,
};
use o3::{
    base::{cell::region, num::bounded},
    depot::{self, queue::links},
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
        self,
        id: conn::Id<'d, KeyTag<ID>>,
        lane: Orders<'_, 'd>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<(), Reason> {
        let core = self.core;
        let slot = self.slot();
        let (_, phase) = slot.current(id).ok_or(Reason::PrepareReplies)?;
        if lane.depth(token) != Depth::ZERO {
            return Err(Reason::PrepareRetained);
        }
        if !matches!(phase, Lifecycle::Handshaking) {
            return Err(Reason::PrepareReady);
        }
        // SAFETY: Handshaking has no value borrower. Initialize the shared sequence before Ready.
        unsafe { (*slot.value.get()).sequence = Sequence::INITIAL };
        slot.set_access(Kind::Shared, false);
        self.insert(0);
        let live = &core.index.live;
        if let Some(next) = bounded::raw::U32::new(live.get().get() + 1) {
            live.set(next);
        }
        core.wake_ready();
        if core.index.all_ready() {
            core.signals.clear_open();
        }
        Ok(())
    }

    pub(crate) fn slot(&self) -> &'a Row<'d, ID> {
        // SAFETY: lookup admits this index in exactly this retained shared owner.
        unsafe { self.core.index.values().get_unchecked(self.index.get()) }
    }

    fn insert(self, depth: usize) {
        use ready::raw::Order as _;
        // SAFETY: only a previously unlisted member is inserted with no prior rank.
        unsafe { self.core.index.order.insert(self.index, None, depth) };
    }

    fn unlist(self) {
        // SAFETY: the transition out of Shared/nonreceiving still owns its listed member.
        unsafe { super::Listed::current(self) }.detach();
    }

    fn notify(self, slot: &Row<'d, ID>) {
        let hook = slot.hook();
        if !slot.waiter.is_empty() && !self.index.is_linked(hook) {
            let index = &self.core.index;
            // SAFETY: this waiting row is detached from its own index's ring.
            let vacant = unsafe { links::raw::Detached::new(hook, self.index) };
            unsafe { index.transactions.push(index.values(), vacant) };
        }
    }

    pub(crate) fn abort<const FINAL: bool, const WAKE: bool>(
        core: &'a Shared<'d, ID, P>,
        target: &Transaction<'d, ID>,
        cause: &crate::Error,
    ) {
        let Some(entry) = Self::lookup(core, target.conn.index().into()) else {
            return;
        };
        let slot = entry.slot();
        let Some((bound, access, recv)) = slot.owner::<FINAL>(target) else {
            return;
        };
        entry.close_bound(slot, Some((access, recv)), cause, Disposition::Reconnect);
        if WAKE {
            bound.ready.wake();
        }
    }

    fn close_bound(
        self,
        slot: &Row<'d, ID>,
        access: Option<(Kind, bool)>,
        cause: &crate::Error,
        fate: Disposition,
    ) {
        slot.start_close(cause, fate);
        if let Some((access, recv)) = access {
            let one = bounded::raw::U32::exact::<1>();
            let live = &self.core.index.live;
            if let Some(next) = live.get().checked_sub(one) {
                live.set(next);
            }
            match access {
                Kind::Reserved | Kind::Held | Kind::Finalizing => {
                    if access != Kind::Finalizing {
                        let blockers = &self.core.index.blockers;
                        if let Some(next) = blockers.get().checked_sub(one) {
                            blockers.set(next);
                        }
                    }
                    self.notify(slot);
                }
                Kind::Shared if !recv => self.unlist(),
                Kind::Shared | Kind::Draining => {}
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

    fn update_depth(&self, slot: &Row<'d, ID>, access: Kind, recv: bool, depth: Depth) {
        match access {
            Kind::Shared if !recv => {
                // SAFETY: this phase retains its listed member throughout reweighting.
                unsafe { super::Listed::current(*self) }.reweight(slot, depth);
            }
            Kind::Draining if slot.is_settled() => {
                let Some((bound, _)) = slot.snapshot() else {
                    return;
                };
                self.close_bound(
                    slot,
                    Some((Kind::Draining, recv)),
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
        let next = slot
            .pending
            .get()
            .checked_sub(bounded::raw::U32::exact::<1>())?;
        slot.pending.set(next);
        match (kind, status) {
            (Kind::Shared | Kind::Draining, _) => {
                self.update_depth(slot, kind, recv, depth);
                return Some(Readiness::Ready);
            }
            (Kind::Reserved, Status::Transaction) => {
                slot.set_access(Kind::Held, recv);
            }
            (Kind::Reserved | Kind::Held, _) => {}
            (Kind::Finalizing, Status::Transaction) => {
                return Some(Readiness::Pending);
            }
            (Kind::Finalizing, Status::Idle) => {
                slot.set_access(Kind::Shared, recv);
                if !recv {
                    self.insert(if P::Order::RANKED {
                        depth.get() + slot.barriers()
                    } else {
                        0
                    });
                }
            }
        }
        self.notify(slot);
        self.core.wake_ready();
        Some(Readiness::Ready)
    }

    pub(in crate::port) fn try_register(
        self,
        waiter: pin::Pin<&wait::Waiter<'a, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        let index = &self.core.index;
        if !context.waker().belongs_to(index.driver) {
            return Err(wait::Error::Foreign);
        }
        let row = self.slot();
        row.waiter.try_register(waiter, context)?;
        if self.index.is_linked(row.hook()) {
            // SAFETY: this waiter just observed its condition still pending. Discard the older notification.
            unsafe {
                index
                    .transactions
                    .unlink::<false, 0>(index.values(), self.index)
            };
        }
        Ok(())
    }

    pub(crate) fn close<const WAKE: bool, const REPORT: bool>(
        core: &'a Shared<'d, ID, P>,
        id: conn::Id<'d, KeyTag<ID>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) {
        let Some(entry) = Self::lookup(core, id.index().into()) else {
            return;
        };
        let slot = entry.slot();
        let Some((bound, phase)) = slot.current(id) else {
            return;
        };
        match phase {
            Lifecycle::Closing { disposition: prior } => {
                if fate == Disposition::Permanent {
                    // SAFETY: this arm retains the same initialized Closing failure.
                    *cause = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
                    if prior == Disposition::Reconnect {
                        slot.phase
                            .set(Some(Lifecycle::Closing { disposition: fate }));
                    }
                }
            }
            Lifecycle::Handshaking => entry.close_bound(slot, None, cause, fate),
            Lifecycle::Ready {
                access,
                receiving: recv,
            } => {
                entry.close_bound(slot, Some((access, recv)), cause, fate);
            }
        }
        if REPORT && fate == Disposition::Permanent {
            core.fail(*cause);
        }
        if WAKE {
            bound.ready.wake();
        }
    }
}
