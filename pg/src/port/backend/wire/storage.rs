use std::num::NonZero;

use dope::core::driver::route::table::conn::Capacity;
use o3::buffer::{
    pool,
    pool::{owners, state},
};

use crate::{port::backend::wire::Payload, protocol::messages::Fe};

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
