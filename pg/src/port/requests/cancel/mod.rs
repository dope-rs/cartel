use crate::{api::tx::control::error::Inactive, protocol::messages::Fe};
use dope::{
    core::driver::route::{KeyTag, table::conn::Capacity},
    manifold::client::{conn, side::registry},
    net::link::egress::data,
};
use o3::{
    buffer::{
        pool::{self, owners, state},
        write,
    },
    mem::Return,
};
use std::{mem::size_of, num::NonZero};
use zeroize::Zeroize;

mod sealed;
pub(crate) use sealed::keys::Bound;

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

type Payload = data::Frame<Wipe>;

#[doc(hidden)]
pub struct Wipe;

impl Return for Wipe {
    type Item = pool::Span<owners::Plain<pool::Width<16>>>;

    fn return_item(self, mut item: Self::Item) {
        item.as_mut_slice().zeroize();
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

    fn acquire(&self, key: &write::raw::Secret<8, 4>) -> Option<Payload> {
        const HEADER: [u8; 8] = ((16u64 << 32) | Fe::CANCEL as u64).to_be_bytes();
        let span = key.copy(&self.pool, &HEADER)?;
        Some(Payload::new(span, Wipe))
    }
}
