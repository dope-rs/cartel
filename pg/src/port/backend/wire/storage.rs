use std::num::NonZero;

use dope::{
    core::driver::route::{KeyTag, table::conn::Capacity},
    manifold::client::conn,
};
use o3::buffer::{
    pool,
    pool::{owners, state},
};

use crate::{
    port::backend::{Backend, wire::Payload},
    protocol::messages::Fe,
};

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

    pub(in crate::port) fn acquire<'d, const ID: u8>(
        &self,
        target: conn::Id<'d, KeyTag<ID>>,
        key: &[u8; 8],
    ) -> Option<Backend<'d, ID>> {
        const HEADER: [u8; 8] = ((16u64 << 32) | Fe::CANCEL_REQUEST as u64).to_be_bytes();
        Some(Backend {
            target,
            payload: Payload(self.pool.copy([&HEADER, key])?),
        })
    }
}
