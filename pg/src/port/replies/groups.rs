//! Admission-owned diagnostic storage for explicitly synchronized groups.

use crate::{
    api::results::group::Position,
    port::config::{Error, Groups},
    reply::group,
};
use cartel_core::reply::usage;
use o3::{
    alloc::array,
    base::cell::region,
    buffer::pool,
    depot::{
        arena::{
            self,
            pool::{recycle, shared},
        },
        capacity,
    },
};
use std::{mem::MaybeUninit, num::NonZero, slice};

pub(crate) struct Access<'d> {
    bytes: pool::Pool,
    owners: recycle::Store<shared::Resident<State<'d>>>,
    records: recycle::Store<group::Records>,
    _backing: array::raw::Block<MaybeUninit<group::Record>, NonZero<usize>>,
    region: region::Identity<'d, 1>,
    limits: (NonZero<usize>, NonZero<usize>),
}

struct Active {
    records: std::ptr::NonNull<arena::pool::raw::Entry<group::Records>>,
    bytes: pool::Span,
}

pub(crate) struct Collector {
    limits: (NonZero<usize>, NonZero<usize>),
    active: Option<Active>,
}

pub(crate) type State<'d> = region::Value<region::Identity<'d, 1>, Collector>;
pub(crate) type Owner<'a, 'd> = arena::pool::raw::Shared<'a, State<'d>>;

pub(crate) trait Release<'a, 'd> {
    fn release(self, lane: super::Orders<'a, 'd>);
}

impl<'a, 'd> Release<'a, 'd> for () {
    fn release(self, _: super::Orders<'a, 'd>) {}
}

impl<'d> Access<'d> {
    pub(crate) fn try_new(
        layout: Layout,
        region: region::Identity<'d, 1>,
    ) -> Result<Self, crate::port::Build> {
        let mut backing = layout
            .records
            .try_allocate(())
            .map_err(crate::port::Build::GroupRecords)?;
        let records = backing.as_mut_ptr();
        let width = layout.limits.records.get();
        let records = recycle::Store::try_from_fn(layout.groups, |index| {
            let chunk =
                unsafe { slice::from_raw_parts_mut(records.add(index as usize * width), width) };
            unsafe { group::Records::new(std::ptr::NonNull::from(chunk)) }
        })
        .map_err(crate::port::Build::GroupRecordPool)?;
        let owners =
            recycle::Store::try_new(layout.groups).map_err(crate::port::Build::GroupOwners)?;
        let bytes = pool::Pool::try_from(layout.bytes).map_err(crate::port::Build::GroupBytes)?;
        Ok(Self {
            bytes,
            owners,
            records,
            _backing: backing,
            region,
            limits: (layout.limits.records, layout.limits.bytes),
        })
    }

    pub(crate) fn prepare(
        &self,
    ) -> Result<
        arena::pool::raw::Unique<'_, shared::Resident<State<'d>>, (), shared::Initialized>,
        crate::Error,
    > {
        let owner = self
            .owners
            .vacancies()
            .vacancy()
            .ok_or(crate::Error::GroupOwnerCapacity)?;
        let mut records = self
            .records
            .vacancies()
            .take()
            .ok_or(crate::Error::GroupRecordCapacity)?;
        let bytes = self
            .bytes
            .acquire()
            .ok_or(crate::Error::GroupBytesCapacity)?;
        records.get_mut().get_mut().clear();
        Ok(owner.reserve().begin(self.region.bind(Collector {
            limits: self.limits,
            active: Some(Active {
                records: records.into_raw(),
                bytes,
            }),
        })))
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        unsafe { drop(arena::pool::raw::Unique::from_raw(self.records)) };
    }
}

impl Collector {
    pub(crate) fn usage(&self) -> usage::Usage {
        usage::Usage::new(
            usage::Bytes::new(self.limits.1.get()),
            usage::Values::new(self.limits.0.get()),
        )
    }

    pub(crate) fn record(
        &mut self,
        position: Position,
        payload: &[u8],
    ) -> Result<(), crate::Error> {
        let Some(active) = self.active.as_mut() else {
            return Ok(());
        };
        let Active { records, bytes } = active;
        // SAFETY: this collector owns the entry whose repr(C) first field is Records.
        let records = unsafe { (*records).cast::<group::Records>().as_mut() };
        let Some(record) = records.vacancy() else {
            return Err(crate::Error::GroupDiagnosticRecords {
                capacity: self.limits.0,
            });
        };
        let start = bytes.len() as u32;
        bytes
            .try_append(payload)
            .map_err(crate::Error::GroupDiagnosticBytes)?
            .commit();
        record.commit(group::Record {
            position,
            start,
            end: bytes.len() as u32,
        });
        Ok(())
    }

    pub(crate) fn resolve(&mut self, position: Position) -> bool {
        let Some(active) = self.active.as_mut() else {
            return false;
        };
        // SAFETY: this collector owns the entry whose repr(C) first field is Records.
        unsafe { active.records.cast::<group::Records>().as_mut() }.resolve(position)
    }
}

impl<'d> Access<'d> {
    pub(crate) fn snapshot<'a>(
        token: &mut region::Token<region::Identity<'d, 1>>,
        owner: &Owner<'a, 'd>,
        lane: super::Orders<'a, 'd>,
    ) -> group::Ledger<'a> {
        let collector = token.borrow_mut(owner);
        let Some(active) = collector.active.take() else {
            return group::Ledger::empty();
        };
        let usage = collector.usage();
        let active = std::mem::ManuallyDrop::new(active);
        // SAFETY: the observer's original Access loan keeps the same record store live; active is consumed once.
        let records = unsafe { arena::pool::raw::Unique::from_raw(active.records) };
        let bytes = unsafe { std::ptr::read(&active.bytes) };
        // SAFETY: taking active consumes this group's unchanged reservation on this original lane.
        unsafe { lane.release_reserved(usage) };
        if records.get().get_ref().len() == 0 {
            return group::Ledger::empty();
        }
        group::Ledger {
            inner: Some(group::Retained {
                records,
                bytes: bytes.freeze().into_shared(),
            }),
        }
    }
}

impl<'a, 'd> Release<'a, 'd> for Owner<'a, 'd> {
    fn release(self, lane: super::Orders<'a, 'd>) {
        let Some(mut owner) = self.into_unique() else {
            return;
        };
        let collector = owner.get_mut();
        if let Some(active) = collector.active.take() {
            let usage = collector.usage();
            drop(active);
            // SAFETY: last-edge active owns this group's sole unchanged reservation.
            unsafe { lane.release_reserved(usage) };
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Layout {
    limits: Groups,
    groups: capacity::Count,
    records: array::Plan<group::Record, NonZero<usize>>,
    bytes: pool::Layout,
}

impl Layout {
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
            pool::Layout::new(limits.active.get(), limits.bytes.get()).map_err(Error::GroupPool)?;
        Ok(Self {
            limits,
            groups,
            records,
            bytes,
        })
    }
}
