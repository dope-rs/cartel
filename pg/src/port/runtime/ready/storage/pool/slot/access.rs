use std::num;

use super::Lifecycle;
use crate::{
    port::{Disposition, pool::slot},
    protocol::runtime::{ready, tx::poll},
};
use cartel_core::reply::order::Depth;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{base::cell::region, depot};
use ready::storage::Order as _;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Sequence(u64);

impl Sequence {
    pub(crate) const INITIAL: Self = Self(0);

    const fn next(self) -> Option<Generation> {
        match num::NonZero::<u64>::new(self.0.wrapping_add(1)) {
            Some(next) => Some(Generation(next)),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Generation(num::NonZero<u64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Transaction<'d, const ID: u8> {
    pub(crate) conn: conn::Id<'d, KeyTag<ID>>,
    pub(crate) generation: Generation,
}

/// A synchronous admission retains its original connection and next generation.
pub(crate) struct Reservation<'a, 'd, const ID: u8> {
    pub(in crate::port::runtime::ready::storage::pool) slot: &'a slot::Slot<'d, ID>,
    id: Transaction<'d, ID>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Kind {
    Shared,
    Reserved,
    Held,
    Finalizing,
    Draining,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum State {
    Shared,
    Reserved(Generation),
    Held(Generation),
    Finalizing(Generation),
    Draining,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Finalization<'d, const ID: u8> {
    Pending(Transaction<'d, ID>),
    Reusable(Transaction<'d, ID>),
    Lost(Transaction<'d, ID>),
}

impl<'d, const ID: u8> Finalization<'d, ID> {
    pub(crate) const fn id(self) -> Transaction<'d, ID> {
        match self {
            Self::Pending(id) | Self::Reusable(id) | Self::Lost(id) => id,
        }
    }
}

impl<'a, 'd, const ID: u8> Reservation<'a, 'd, ID> {
    pub(crate) fn commit(self) -> Transaction<'d, ID> {
        // SAFETY: the selected Shared slot has no outstanding value borrow.
        unsafe { (*self.slot.value.get()).generation = self.id.generation };
        self.slot.set_access(Kind::Reserved);
        self.id
    }

    pub(crate) fn reserve<P: ready::Policy>(
        listed: &ready::Listed<'a, 'd, ID, P>,
    ) -> Result<Self, conn::Id<'d, KeyTag<ID>>> {
        let slot = listed.slot();
        // SAFETY: Listed is issued only by this owner's Shared ready index.
        // No callback or suspension occurs before admission commits or rejects it.
        let seq = unsafe { (*slot.value.get()).sequence };
        let bound = slot::Slot::bound(unsafe { depot::raw::Proof::new(slot) });
        let Some(next) = seq.next() else {
            slot.set_access(Kind::Draining);
            return Err(bound.token);
        };
        Ok(Self {
            slot,
            id: Transaction {
                conn: bound.token,
                generation: next,
            },
        })
    }
}

impl<'d, const ID: u8> slot::Slot<'d, ID> {
    pub(crate) fn access(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<State> {
        self.current(token)?;
        match self.phase.get() {
            Some(Lifecycle::Ready { access, .. }) => Some(self.access_value(access)),
            _ => None,
        }
    }

    pub(crate) fn finalize(&self, id: Transaction<'d, ID>) -> Finalization<'d, ID> {
        match self.access(id.conn) {
            Some(State::Held(generation)) if generation == id.generation => {
                self.set_access(Kind::Finalizing);
                Finalization::Pending(id)
            }
            Some(_) => Finalization::Reusable(id),
            None => Finalization::Lost(id),
        }
    }
}

impl<'d, const ID: u8, P: ready::Policy> ready::Entry<'_, 'd, ID, P> {
    pub(crate) fn set_receiving(
        &mut self,
        receiving: bool,
        orders: crate::port::replies::Orders<'_, 'd>,
        token: &region::Token<region::Identity<'d>>,
    ) {
        let slot = self.slot();
        let Some(Lifecycle::Ready {
            access,
            receiving: current,
        }) = slot.phase.get()
        else {
            return;
        };
        if current == receiving {
            return;
        }
        slot.phase.set(Some(Lifecycle::Ready { access, receiving }));
        let entry = Self {
            core: self.core,
            index: self.index,
        };
        if receiving {
            if let Some(listed) = entry.listed() {
                listed.remove();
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
        match self.slot().phase.get() {
            Some(Lifecycle::Ready {
                access: Kind::Shared,
                ..
            }) => self.reprioritize(depth),
            Some(Lifecycle::Ready {
                access: Kind::Draining,
                ..
            }) => self.drain(depth),
            _ => {}
        }
    }

    #[cold]
    fn drain(&mut self, depth: Depth) {
        let slot = self.slot();
        if depth.get() != 0 || !slot.settled() {
            return;
        }
        // SAFETY: both private callers retain this exact Ready/Draining binding.
        let id = slot::Slot::bound(unsafe { depot::raw::Proof::new(slot) }).token;
        let entry = Self {
            core: self.core,
            index: self.index,
        };
        if let Some(wake) = entry.close(id, &mut crate::Error::Closed, Disposition::Reconnect) {
            wake.wake();
        }
    }

    pub(crate) fn try_settle(
        &mut self,
        status: poll::Status,
        depth: Depth,
    ) -> Option<poll::Readiness> {
        let slot = self.slot();
        let (access, receiving) = match slot.phase.get() {
            Some(Lifecycle::Ready { access, receiving }) => (slot.access_value(access), receiving),
            Some(Lifecycle::Closing { .. }) => return Some(poll::Readiness::Ready),
            None | Some(Lifecycle::Handshaking) => return None,
        };
        slot.try_settle()?;
        let generation = match (access, status) {
            (State::Shared, _) => {
                self.reprioritize(depth);
                return Some(poll::Readiness::Ready);
            }
            (State::Draining, _) => {
                self.drain(depth);
                return Some(poll::Readiness::Ready);
            }
            (State::Reserved(generation), poll::Status::Transaction) => {
                slot.set_access(Kind::Held);
                generation
            }
            (State::Reserved(generation) | State::Held(generation), _) => generation,
            (State::Finalizing(_), poll::Status::Transaction) => {
                return Some(poll::Readiness::Pending);
            }
            (State::Finalizing(generation), poll::Status::Idle) => {
                // Sequence and Generation are transparent u64 representations.
                // The committed nonzero generation is the next Shared sequence.
                slot.set_access(Kind::Shared);
                if !receiving {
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
                generation
            }
        };
        // SAFETY: only the retained Ready transaction branches reach this wake.
        let conn = slot::Slot::bound(unsafe { depot::raw::Proof::new(slot) }).token;
        self.wake_tx(conn, generation);
        Some(poll::Readiness::Ready)
    }
}

const _: () = {
    assert!(std::mem::size_of::<Sequence>() == std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<Generation>() == std::mem::size_of::<u64>());
    assert!(
        std::mem::size_of::<Reservation<'static, 'static, 0>>()
            == std::mem::size_of::<(&(), Transaction<'static, 0>)>()
    );
    assert!(
        std::mem::size_of::<Option<Reservation<'static, 'static, 0>>>()
            == std::mem::size_of::<Reservation<'static, 'static, 0>>()
    );
    assert!(
        std::mem::size_of::<Option<Transaction<'static, 0>>>()
            == std::mem::size_of::<Transaction<'static, 0>>()
    );
};
