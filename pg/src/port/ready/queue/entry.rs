use crate::port::{
    Disposition, Orders, Responses, Row,
    ready::{
        Policy,
        queue::Peer,
        targets::{Sequence, Transaction},
    },
    sessions::{
        Shared,
        peers::{Bound, Kind, Lifecycle, Readiness, Status},
    },
};
use crate::protocol::Reason;
use cartel_core::reply::order::Depth;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use dope_fiber::task::{context::Context, wait};
use o3::{
    base::cell::region,
    depot::queue::{links, round::Policy as _},
};
use std::pin;

#[derive(Clone, Copy)]
pub(crate) struct Entry<'a, 'd, const ID: u8, P: Policy>(
    pub(in crate::port::ready) Peer<'a, 'd, ID, P>,
);

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn slot(&self) -> &'a Row<'d, ID> {
        self.0.row()
    }

    pub(crate) fn lookup(core: &'a Shared<'d, ID, P>, index: links::Index) -> Option<Self> {
        core.index.table.entry(index).map(Self)
    }

    pub(crate) fn try_ready(
        self,
        id: conn::Id<'d, KeyTag<ID>>,
        replies: &Responses<'d, ID>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<(), Reason> {
        let table = self.0.owner();
        let state = table.state();
        let slot = self.slot();
        let (_, phase) = slot.current(id).ok_or(Reason::PrepareReplies)?;
        if replies.lane(slot.lane).depth(token) != Depth::ZERO {
            return Err(Reason::PrepareRetained);
        }
        if !matches!(phase, Lifecycle::Handshaking) {
            return Err(Reason::PrepareReady);
        }
        slot.sequence.set(Sequence::INITIAL);
        slot.set_access(Kind::Shared, false);
        self.0.insert(0);
        let live = &state.live;
        live.set(live.get() + 1);
        state.signals.wake_ready();
        if live.get() as usize == table.values().len() {
            state.signals.clear_open();
        }
        Ok(())
    }

    pub(crate) fn abort<const FINAL: bool, const WAKE: bool>(
        core: &'a Shared<'d, ID, P>,
        target: &Transaction<'d, ID>,
        cause: &crate::Error,
    ) {
        let Some(entry) = Entry::lookup(core, target.conn.index().into()) else {
            return;
        };
        let Some((bound, access, recv)) = entry.slot().owner::<FINAL>(target) else {
            return;
        };
        entry.close_bound(Some((access, recv)), cause, Disposition::Reconnect);
        if WAKE {
            bound.ready.wake();
        }
    }

    pub(crate) fn set_receive(
        &mut self,
        recv: bool,
        orders: Orders<'_, 'd, ID>,
        token: &region::Token<region::Identity<'d>>,
    ) {
        let slot = self.slot();
        let Some((_, access, current)) = slot.active() else {
            return;
        };
        if current == recv {
            return;
        }
        slot.set_access(access, recv);
        if matches!(access, Kind::Shared) {
            if recv {
                self.0.remove();
            } else {
                self.0.insert(if P::Order::RANKED {
                    orders.depth(token).get() + slot.barriers()
                } else {
                    0
                });
            }
        }
        if !recv {
            self.0.owner().state().signals.wake_ready();
        }
    }

    pub(crate) fn reindex(&mut self, depth: Depth) {
        if let Some((bound, access, recv)) = self.slot().active() {
            self.update_depth(bound, access, recv, depth);
        }
    }

    pub(crate) fn try_settle(&mut self, status: Status, depth: Depth) -> Option<Readiness> {
        let slot = self.slot();
        let (bound, phase) = slot.settle()?;
        let (kind, recv) = match phase {
            Lifecycle::Ready {
                access,
                receiving: recv,
                ..
            } => (access, recv),
            Lifecycle::Closing { .. } => return Some(Readiness::Ready),
            Lifecycle::Handshaking => return None,
        };
        match (kind, status) {
            (Kind::Shared | Kind::Draining, _) => {
                self.update_depth(bound, kind, recv, depth);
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
                    self.0.insert(if P::Order::RANKED {
                        depth.get() + slot.barriers()
                    } else {
                        0
                    });
                }
            }
        }
        self.notify();
        self.0.owner().state().signals.wake_ready();
        Some(Readiness::Ready)
    }

    pub(crate) fn close<const WAKE: bool, const REPORT: bool>(
        core: &'a Shared<'d, ID, P>,
        id: conn::Id<'d, KeyTag<ID>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) {
        let Some(entry) = Entry::lookup(core, id.index().into()) else {
            return;
        };
        let slot = entry.slot();
        let Some((bound, mut phase)) = slot.current(id) else {
            return;
        };
        match phase {
            Lifecycle::Closing {
                disposition: ref mut old,
                cause: prior,
            } => {
                if fate == Disposition::Permanent {
                    *cause = prior;
                    if *old == Disposition::Reconnect {
                        *old = fate;
                        slot.phase.set(Some((bound, phase)));
                    }
                }
            }
            Lifecycle::Handshaking => entry.close_bound(None, cause, fate),
            Lifecycle::Ready {
                access,
                receiving: recv,
                ..
            } => {
                entry.close_bound(Some((access, recv)), cause, fate);
            }
        }
        if REPORT && fate == Disposition::Permanent {
            core.fail(*cause);
        }
        if WAKE {
            bound.ready.wake();
        }
    }

    fn notify(self) {
        if !self.slot().waiter.is_empty() {
            self.0.notify();
        }
    }

    fn close_bound(self, access: Option<(Kind, bool)>, cause: &crate::Error, fate: Disposition) {
        self.slot().start_close(cause, fate);
        if let Some((access, recv)) = access {
            let index = self.0.owner().state();
            index.live.set(index.live.get() - 1);
            match access {
                Kind::Reserved | Kind::Held => {
                    index.blockers.set(index.blockers.get() - 1);
                    self.notify();
                }
                Kind::Finalizing => self.notify(),
                Kind::Shared if !recv => self.0.remove(),
                Kind::Shared | Kind::Draining => {}
            }
        }
        self.0.owner().state().signals.wake_ready();
    }

    fn update_depth(self, bound: Bound<'d, ID>, access: Kind, recv: bool, depth: Depth) {
        match access {
            Kind::Shared if !recv && P::Order::RANKED => {
                self.0.reweight(depth.get() + self.slot().barriers());
            }
            Kind::Draining if self.slot().is_settled() => {
                self.close_bound(
                    Some((Kind::Draining, recv)),
                    &crate::Error::Closed,
                    Disposition::Reconnect,
                );
                bound.ready.wake();
            }
            _ => {}
        }
    }

    pub(in crate::port) fn try_register(
        self,
        waiter: pin::Pin<&wait::Waiter<'a, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        let index = self.0.owner().state();
        if !context.waker().belongs_to(index.driver) {
            return Err(wait::Error::Foreign);
        }
        self.slot().waiter.try_register(waiter, context)?;
        self.0.cancel();
        Ok(())
    }
}
