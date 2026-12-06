//! Bounded diagnostics for explicitly synchronized PostgreSQL commands.

use crate::{
    api::results::group::Diagnostic,
    port::config::{Error, Groups},
    reply::server,
};
use o3::{alloc::array, buffer::pool::Layout, depot::capacity};
use std::num::NonZero;

pub(crate) mod raw;

#[derive(Clone, Copy)]
pub(crate) struct Plan {
    limits: Groups,
    groups: capacity::Count,
    records: array::Plan<raw::Record, NonZero<usize>>,
    bytes: Layout,
}

impl Plan {
    pub(crate) const fn limits(self) -> Groups {
        self.limits
    }

    pub(crate) const fn allocated(self) -> usize {
        self.bytes.bytes()
    }

    pub(crate) fn try_new(limits: Groups) -> Result<Self, Error> {
        let groups = capacity::Count::try_from(limits.active.get()).map_err(Error::GroupSlots)?;
        let records =
            limits
                .active
                .checked_mul(limits.records)
                .ok_or(Error::GroupRecordsOverflow {
                    groups: limits.active,
                    records: limits.records,
                })?;
        let records = array::Plan::try_new(records).map_err(Error::GroupRecordsLayout)?;
        limits
            .active
            .get()
            .checked_mul(limits.bytes.get())
            .ok_or(Error::GroupBytesOverflow {
                groups: limits.active,
                bytes: limits.bytes,
            })?;
        let bytes =
            Layout::new(limits.active.get(), limits.bytes.get()).map_err(Error::GroupPool)?;
        Ok(Self {
            limits,
            groups,
            records,
            bytes,
        })
    }
}

/// An immutable snapshot of the diagnostics observed before group completion.
///
/// Its storage remains independent of the query and transaction borrow. A
/// timed-out group's later protocol drain cannot change this snapshot.
pub struct Ledger<'r> {
    inner: Option<raw::Retained<'r>>,
}

impl Ledger<'_> {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = Diagnostic<'_>> {
        raw::Retained::iter(self.inner.as_ref())
    }

    pub(crate) fn command(&self, index: usize) -> Option<server::Fields<'_>> {
        self.inner.as_ref()?.command(u32::try_from(index).ok()?)
    }

    pub fn len(&self) -> usize {
        self.inner.as_ref().map_or(0, raw::Retained::len)
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_none()
    }
}

const _: () = assert!(size_of::<Ledger<'_>>() == 3 * size_of::<usize>());
