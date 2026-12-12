use crate::{api::tx::control::error::Inactive, protocol::messages::Fe};
use dope::{
    core::driver::route::{KeyTag, table::conn::Capacity},
    manifold::client::{conn, side::registry},
    net::link::egress::data,
};
use o3::buffer::{
    Residency,
    pool::{self, owners, state},
};
use std::{mem::size_of, num::NonZero};
use zeroize::Zeroize;

mod sealed;
pub(crate) use sealed::keys::{Bound, Key};

pub struct Control<'d, const ID: u8> {
    pub(crate) cancel: registry::Table<'d, Payload, KeyTag<ID>>,
    pub(crate) buffer: Storage,
}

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

    fn acquire(&self, key: &[u8; 8]) -> Option<Payload> {
        const HEADER: [u8; 8] = ((16u64 << 32) | Fe::CANCEL_REQUEST as u64).to_be_bytes();
        Some(Payload(self.pool.copy(pool::Fragments::new([&HEADER, key]))?))
    }
}
