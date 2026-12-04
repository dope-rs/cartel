use crate::{
    api::tx::control::error::Inactive,
    port::{
        ready,
        sessions::{
            Shared,
            peers::{Lifecycle, Slot},
        },
    },
    protocol::{self, messages::Fe},
};
use dope::{
    core::driver::route::{KeyTag, table::conn::Capacity},
    manifold::client::conn,
    net::link::egress::data,
};
use o3::{
    buffer::{
        Residency,
        pool::{self, owners, state},
    },
    depot::{self, index::Initialized},
};
use std::{mem::size_of, num::NonZero};
use zeroize::Zeroize;

#[derive(Clone, Copy)]
pub(crate) struct Bound<'a, 'd, const ID: u8> {
    pub(super) slot: &'a Slot<'d, ID>,
    pub(super) target: conn::Id<'d, KeyTag<ID>>,
}

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(crate) fn target(self) -> conn::Id<'d, KeyTag<ID>> {
        self.target
    }

    pub(crate) fn try_current(self, pool: &Storage) -> Result<Payload, Rejected<'a, 'd, ID>> {
        let bound = match self.slot.snapshot() {
            Some((bound, Lifecycle::Ready { .. })) => bound,
            None => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Vacant,
                });
            }
            Some((bound, Lifecycle::Handshaking)) => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Handshaking(bound.token),
                });
            }
            Some((bound, Lifecycle::Closing { disposition: fate })) => {
                // SAFETY: the same synchronous snapshot proves this failure initialized.
                let failure = Slot::failure(unsafe { depot::raw::Proof::new(self.slot) });
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Closing {
                        target: bound.token,
                        cause: failure,
                        disposition: fate,
                    },
                });
            }
        };
        if bound.token != self.target {
            return Err(Rejected::Epoch {
                owner: self,
                observed: bound.token,
            });
        }
        // SAFETY: Bound required a key. Only closing removes it, and the ready
        // epoch still matches. Packet admission cannot reenter or retain the borrow.
        let live =
            unsafe { depot::raw::Proof::<_, Initialized<Key>>::new((&*self.slot.key.get(), ())) };
        pool.acquire(&live.into().0)
            .ok_or_else(|| Rejected::Capacity {
                owner: self,
                slots: pool.capacity(),
            })
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Bound<'static, 'static, 0>>()
            == std::mem::size_of::<(&(), conn::Id<'static, KeyTag<0>>)>()
    );
};

pub(crate) enum Rejected<'a, 'd, const ID: u8> {
    Capacity {
        owner: Bound<'a, 'd, ID>,
        slots: NonZero<usize>,
    },
    Inactive {
        owner: Bound<'a, 'd, ID>,
        observed: Inactive<'d, ID>,
    },
    Epoch {
        owner: Bound<'a, 'd, ID>,
        observed: conn::Id<'d, KeyTag<ID>>,
    },
}

pub(crate) struct Key([u8; 8]);

impl Drop for Key {
    fn drop(&mut self) {
        self.0[4..].zeroize();
    }
}

impl Key {
    pub(crate) fn try_install<'d, const ID: u8, P: ready::Policy>(
        core: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        data: protocol::Wire<'_>,
    ) -> Result<(), protocol::Reason> {
        let Ok(bytes) = <&[u8; 8]>::try_from(data.as_slice()) else {
            return Err(protocol::Reason::BackendKeyWidth {
                actual: data.length(),
            });
        };
        let Some(slot) = core
            .connection(token)
            .filter(|slot| matches!(slot.phase.get(), Some(Lifecycle::Handshaking)))
        else {
            return Err(protocol::Reason::BackendKeyStale);
        };
        // SAFETY: key access is synchronous on this worker and no borrow escapes.
        unsafe { &mut *slot.key.get() }
            .vacant()
            .ok_or(protocol::Reason::DuplicateBackendKey)?
            .insert(Key(*bytes));
        Ok(())
    }

    pub(crate) fn cancel<'a, 'd, const ID: u8, P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        target: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Bound<'a, 'd, ID>, i32)> {
        let slot = core
            .connection(target)
            .filter(|slot| matches!(slot.phase.get(), Some(Lifecycle::Ready { .. })))?;
        // SAFETY: only the copied PID leaves this synchronous lookup.
        let key = unsafe { &*slot.key.get() }.get()?;
        let [a, b, c, d, ..] = key.0;
        Some((Bound { slot, target }, i32::from_be_bytes([a, b, c, d])))
    }
}
#[repr(transparent)]
#[doc(hidden)]
pub struct Payload(pool::Span<owners::Plain<pool::Width<16>>, pool::Owned, state::Uninit>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl Residency for Payload {
    fn resident(&self) -> usize {
        self.0.capacity().get() as usize
    }
}

// SAFETY: The exclusive lease retains one immutable, fully initialized 16-byte
// prefix until Drop clears it immediately before returning the pool slot.
unsafe impl<'d> data::raw::Contiguous<'d> for Payload {}

// SAFETY: the lease retains the pool allocation and the exclusive physical slot
// across owner moves. Only destruction clears and returns that exact slot.
unsafe impl<'d> data::raw::StableOwner<'d> for Payload {}

impl Drop for Payload {
    fn drop(&mut self) {
        self.0.as_mut_slice().zeroize();
    }
}

const _: () = assert!(size_of::<Payload>() == 2 * size_of::<usize>());

pub(crate) struct Storage {
    pool: pool::Pool<state::Uninit, owners::Plain<pool::Width<16>>>,
    slots: NonZero<usize>,
}

impl Storage {
    pub(in crate::port) fn try_new(capacity: Capacity) -> Result<Self, pool::CreateError> {
        let slots = capacity.nonzero();
        let layout = pool::Width::new(slots.get()).map_err(pool::CreateError::Layout)?;
        let pool = pool::Pool::try_from(layout).map_err(pool::CreateError::Exhausted)?;
        Ok(Self { pool, slots })
    }

    pub(in crate::port) const fn capacity(&self) -> NonZero<usize> {
        self.slots
    }

    pub(in crate::port) fn acquire(&self, key: &[u8; 8]) -> Option<Payload> {
        const HEADER: [u8; 8] = ((16u64 << 32) | Fe::CANCEL_REQUEST as u64).to_be_bytes();
        Some(Payload(self.pool.copy([&HEADER, key])?))
    }
}
