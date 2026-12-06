use crate::{
    api::results::group::{Diagnostic, Position},
    port::{
        Build, Orders,
        replies::{
            Kind, Tag,
            groups::{Ledger, Plan},
        },
    },
    reply::{self, server},
};
use cartel_core::reply::usage;
use o3::{
    alloc::array,
    base::cell::region,
    buffer::pool::{Frozen, Owned, Pool, Span, owners},
    depot::arena::pool::{self, recycle, shared},
};
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    num::NonZero,
    ptr::{self, NonNull},
    slice,
};

#[derive(Clone, Copy, Debug)]
pub(super) struct Record {
    position: Position,
    start: u32,
    end: u32,
}

impl Record {
    fn fields<'a>(&self, bytes: &'a [u8]) -> server::Fields<'a> {
        // SAFETY: the frozen span holds all bytes of the parsed Plan committed at this range.
        let payload = unsafe { bytes.get_unchecked(self.start as usize..self.end as usize) };
        unsafe { reply::raw::server_fields(payload) }
    }
}

pub(super) struct Retained<'r> {
    records: pool::raw::Unique<'r, Records>,
    bytes: Span<owners::Plain, Owned, Frozen>,
}

impl Retained<'_> {
    pub(super) fn iter(retained: Option<&Self>) -> impl ExactSizeIterator<Item = Diagnostic<'_>> {
        let (records, bytes) = match retained {
            Some(retained) => (
                retained.records.get().get_ref().as_slice(),
                retained.bytes.as_slice(),
            ),
            None => (&[][..], &[][..]),
        };
        records.iter().map(move |record| Diagnostic {
            position: record.position,
            fields: record.fields(bytes),
        })
    }

    pub(super) fn command(&self, index: u32) -> Option<server::Fields<'_>> {
        let position = Position::Command(index);
        let record = self
            .records
            .get()
            .get_ref()
            .as_slice()
            .iter()
            .find(|record| record.position == position)?;
        Some(record.fields(self.bytes.as_slice()))
    }

    pub(super) fn len(&self) -> usize {
        self.records.get().len
    }
}

#[derive(Debug)]
struct Records {
    slots: NonNull<[MaybeUninit<Record>]>,
    len: usize,
    unknown: Option<NonZero<usize>>,
}

impl Records {
    fn as_slice(&self) -> &[Record] {
        // SAFETY: append publishes each initialized record before increasing the length.
        unsafe { slice::from_raw_parts(self.slots.cast::<Record>().as_ptr(), self.len) }
    }
}

struct Active {
    records: NonNull<pool::raw::Entry<Records>>,
    bytes: Span,
}

impl Active {
    fn parts(&mut self) -> (&mut Records, &mut Span) {
        // SAFETY: this reservation exclusively owns the pool entry's first, initialized field.
        (
            unsafe { self.records.cast::<Records>().as_mut() },
            &mut self.bytes,
        )
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        // SAFETY: Active retains exactly one original record reservation until transfer.
        unsafe { drop(pool::raw::Unique::from_raw(self.records)) };
    }
}

const _: () = {
    assert!(size_of::<Records>() == 4 * size_of::<usize>());
    assert!(size_of::<Record>() == 4 * size_of::<u32>());
};

pub(crate) struct Access<'d> {
    bytes: Pool,
    owners: recycle::Store<shared::Resident<State<'d>>>,
    records: recycle::Store<Records>,
    _backing: array::raw::Block<MaybeUninit<Record>, NonZero<usize>>,
    region: region::Identity<'d, 1>,
    limits: (NonZero<usize>, NonZero<usize>),
}

pub(crate) struct Collector {
    limits: (NonZero<usize>, NonZero<usize>),
    active: Option<Active>,
}

pub(crate) type State<'d> = region::Value<region::Identity<'d, 1>, Collector>;
pub(crate) type Owner<'a, 'd> = pool::raw::Shared<'a, State<'d>>;
pub(crate) type Writer<'a, 'd> =
    pool::raw::Unique<'a, shared::Resident<State<'d>>, (), shared::Initialized>;

impl<'d> Access<'d> {
    pub(crate) fn try_new(layout: Plan, region: region::Identity<'d, 1>) -> Result<Self, Build> {
        let mut backing = layout
            .records
            .try_allocate(())
            .map_err(Build::GroupRecords)?;
        let records = backing.as_mut_ptr();
        let width = layout.limits.records.get();
        let records = recycle::Store::try_from_fn(layout.groups, |index| {
            // SAFETY: the plan admits one disjoint width for every initialized pool entry.
            let slots = unsafe { NonNull::new_unchecked(records.add(index as usize * width)) };
            Records {
                slots: NonNull::slice_from_raw_parts(slots, width),
                len: 0,
                unknown: None,
            }
        })
        .map_err(Build::GroupRecordPool)?;
        let owners = recycle::Store::try_new(layout.groups).map_err(Build::GroupOwners)?;
        let bytes = Pool::try_from(layout.bytes).map_err(Build::GroupBytes)?;
        Ok(Self {
            bytes,
            owners,
            records,
            _backing: backing,
            region,
            limits: (layout.limits.records, layout.limits.bytes),
        })
    }

    pub(crate) fn prepare(&self) -> Result<Writer<'_, 'd>, crate::Error> {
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
        let slot = records.get_mut().get_mut();
        slot.len = 0;
        slot.unknown = None;
        Ok(owner.reserve().begin(self.region.bind(Collector {
            limits: self.limits,
            active: Some(Active {
                records: records.into_raw(),
                bytes,
            }),
        })))
    }
}

impl Collector {
    pub(crate) fn usage(&self) -> usage::Usage {
        usage::Usage::new(usage::Bytes::new(self.limits.1.get()), self.limits.0.get())
    }

    pub(crate) fn record<S: ?Sized>(
        &mut self,
        position: Position,
        plan: &reply::Plan<'_, S>,
    ) -> Result<(), crate::Error> {
        let Some(active) = self.active.as_mut() else {
            return Ok(());
        };
        let (records, bytes) = active.parts();
        let slot = unsafe { records.slots.as_mut() }
            .get_mut(records.len)
            .ok_or(crate::Error::GroupDiagnosticRecords {
                capacity: self.limits.0,
            })?;
        let start = bytes.len() as u32;
        bytes
            .try_append(plan.as_slice())
            .map_err(crate::Error::GroupDiagnosticBytes)?
            .commit();
        slot.write(Record {
            position,
            start,
            end: bytes.len() as u32,
        });
        records.len += 1;
        if position == Position::Unknown {
            records.unknown = NonZero::new(records.len);
        }
        Ok(())
    }

    pub(crate) fn unresolved(&mut self) -> Option<&mut Position> {
        let (records, _) = self.active.as_mut()?.parts();
        let index = records.unknown.take()?.get() - 1;
        // SAFETY: only append publishes this index, and new clears it before reuse.
        let record = unsafe {
            records
                .slots
                .as_mut()
                .get_unchecked_mut(index)
                .assume_init_mut()
        };
        Some(&mut record.position)
    }

    /// # Safety
    /// The observer and its outstanding diagnostic credit must belong to this exact lane.
    pub(crate) unsafe fn snapshot<'a, 'd>(
        token: &mut region::Token<region::Identity<'d, 1>>,
        owner: &Owner<'a, 'd>,
        lane: Orders<'a, 'd>,
    ) -> Ledger<'a> {
        let state = token.borrow_mut(owner);
        let Some(active) = state.active.take() else {
            return Ledger::empty();
        };
        let usage = state.usage();
        // SAFETY: taking active consumes this group's unchanged reservation on this original lane.
        unsafe { lane.release(usage) };
        // SAFETY: the observing owner borrows this Access for 'a; transfer each loan once.
        let active = ManuallyDrop::new(active);
        let records = unsafe { pool::raw::Unique::from_raw(active.records) };
        let bytes = unsafe { ptr::read(&active.bytes) };
        if records.get().len == 0 {
            return Ledger::empty();
        }
        Ledger {
            inner: Some(Retained {
                records,
                bytes: bytes.freeze(),
            }),
        }
    }

    /// # Safety
    /// This lane must own the reservation paired with the releasing observer or Sync tag.
    pub(crate) unsafe fn release<'a, 'd>(owner: Owner<'a, 'd>, lane: Orders<'a, 'd>) {
        let Some(mut owner) = owner.into_unique() else {
            return;
        };
        let state = owner.get_mut();
        if let Some(active) = state.active.take() {
            let usage = state.usage();
            drop(active);
            // SAFETY: last-edge active owns this group's sole unchanged reservation.
            unsafe { lane.release(usage) };
        }
    }

    pub(crate) fn diagnostic<'a, 'd>(tag: &'a Tag<'d>) -> Option<(&'a State<'d>, Position)> {
        match &tag.kind {
            Kind::Group(index, group) | Kind::Last(index, group) => {
                // SAFETY: this ordered command precedes its same collector's live Sync edge.
                Some((unsafe { group.as_ref() }, Position::Command(*index)))
            }
            Kind::Sync(edge) => {
                // SAFETY: this Tag owns the same initialized collector edge throughout the borrow.
                Some((
                    unsafe { pool::raw::Shared::value_ptr(*edge).as_ref() },
                    Position::Sync,
                ))
            }
            Kind::Command | Kind::Ready | Kind::Required | Kind::Begin | Kind::Commit => None,
        }
    }

    pub(crate) fn release_tag<'a, 'd>(tag: Tag<'d>, lane: Orders<'a, 'd>) {
        if let Kind::Sync(edge) = tag.kind {
            // SAFETY: this exact Sync transfers its one live counted edge back to its original Access.
            unsafe { Self::release(pool::raw::Shared::from_raw(edge), lane) };
        }
    }
}
