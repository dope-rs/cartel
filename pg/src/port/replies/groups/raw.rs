use crate::{
    api::results::group::{Diagnostic, Position},
    port::{
        self, Build, Orders, Responses,
        replies::{
            self, Batch, Kind, State, Tag,
            groups::{Ledger, Plan},
        },
        requests::Boundary,
    },
    reply::{self, server},
};
use cartel_core::reply::{
    recv::{Accepted, attach},
    usage,
};
use dope_fiber::reply::{recv::groups::Members, retain};
use o3::{
    alloc::array,
    base::cell::region,
    buffer::pool::{Frozen, Owned, Pool, Span, owners},
    depot::{
        self,
        arena::pool::{self, recycle, shared},
        capacity,
    },
};
use std::{
    cell::UnsafeCell,
    mem::{self, MaybeUninit},
    num::NonZero,
    ops,
    ptr::NonNull,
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
        unsafe {
            reply::raw::server_fields(bytes.get_unchecked(self.start as usize..self.end as usize))
        }
    }
}

pub(super) struct Retained<'r> {
    records: &'r Records,
    bytes: Span<owners::Plain, Owned, Frozen>,
}

impl Retained<'_> {
    pub(super) fn iter(retained: Option<&Self>) -> impl ExactSizeIterator<Item = Diagnostic<'_>> {
        let (records, bytes) = match retained {
            Some(retained) => (retained.records.as_slice(), retained.bytes.as_slice()),
            None => (&[][..], &[][..]),
        };
        records.iter().map(move |record| Diagnostic {
            position: record.position,
            fields: record.fields(bytes),
        })
    }

    pub(super) fn command(&self, index: u32) -> Option<server::Fields<'_>> {
        let first = self.records.as_slice().first()?;
        match first.position {
            Position::Command(n) if n == index => Some(first.fields(self.bytes.as_slice())),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct Records {
    slots: NonNull<[MaybeUninit<Record>]>,
    len: usize,
}

impl Records {
    fn as_slice(&self) -> &[Record] {
        // SAFETY: append publishes each initialized record before increasing the length.
        unsafe { slice::from_raw_parts(self.slots.cast::<Record>().as_ptr(), self.len) }
    }
}

struct Active {
    records: NonNull<Records>,
    bytes: Span,
}

const _: () = {
    assert!(size_of::<Records>() == 3 * size_of::<usize>());
    assert!(size_of::<Record>() == 4 * size_of::<u32>());
};

pub(crate) struct Access<'d> {
    bytes: Pool,
    owners: recycle::Store<shared::Resident<State<'d>>>,
    records: array::raw::Block<UnsafeCell<Records>, capacity::Count>,
    _backing: array::raw::Block<MaybeUninit<Record>, NonZero<usize>>,
    region: region::Identity<'d, 1>,
    limits: (NonZero<usize>, NonZero<usize>),
}

pub(crate) struct Collector {
    limits: (NonZero<usize>, NonZero<usize>),
    active: Option<Active>,
}

#[repr(transparent)]
pub(crate) struct Owner<'a, 'd>(pub(in crate::port::replies) pool::raw::Shared<'a, State<'d>>);

#[repr(transparent)]
pub(crate) struct Writer<'a, 'd>(
    pool::raw::Unique<'a, shared::Resident<State<'d>>, shared::Initialized>,
);

#[derive(Clone, Copy)]
struct Commands<'d, const N: usize> {
    batch: Batch,
    group: NonNull<State<'d>>,
}

impl<'d, const N: usize> From<(Commands<'d, N>, usize)> for Tag<'d> {
    fn from((source, index): (Commands<'d, N>, usize)) -> Self {
        Self {
            batch: source.batch,
            kind: if index + 1 == N {
                Kind::Last(index as u32, source.group)
            } else {
                Kind::Group(index as u32, source.group)
            },
        }
    }
}

impl<'p, 'd: 'p, const N: usize> port::raw::Mode<'p, 'd, N> for Writer<'p, 'd> {
    type Observer = [Owner<'p, 'd>; 1];
    type Credit = retain::Reservation<'p, 'd>;
    const ACCEPTED: Accepted = Accepted::Unit;
    fn boundary(&self) -> Boundary {
        Boundary::Group
    }
    fn credit(&mut self, lane: Orders<'p, 'd>) -> Result<Self::Credit, attach::Error> {
        retain::Reservation::try_new(lane, self.0.get_mut().usage()).map_err(attach::Error::Payload)
    }
    fn publish(
        self,
        credit: Self::Credit,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: Batch,
        _: Boundary,
    ) -> (
        Members<impl DoubleEndedIterator<Item = Tag<'d>>, N>,
        Tag<'d>,
    ) {
        let commands = Commands::<N> {
            batch,
            group: NonNull::from(&*self.0),
        };
        let (observed, owner) = self.0.freeze_pair();
        observer.write([Owner(observed)]);
        mem::forget(credit);
        (
            Members::indexed(commands),
            Tag {
                batch,
                kind: Kind::Sync(owner.into_raw()),
            },
        )
    }
}

impl<'d> Access<'d> {
    pub(crate) fn try_new(layout: Plan, region: region::Identity<'d, 1>) -> Result<Self, Build> {
        let mut backing = layout
            .records
            .try_allocate(())
            .map_err(Build::GroupRecords)?;
        let records = backing.as_mut_ptr();
        let width = layout.limits.records.get();
        let mut fill = array::raw::Fill::new(
            array::raw::Block::try_new(layout.groups, ()).map_err(Build::GroupRecordPool)?,
        );
        let records = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index();
                    // SAFETY: the plan admits one disjoint width for every initialized pool entry.
                    let slots = unsafe { NonNull::new_unchecked(records.add(index * width)) };
                    vacant.insert(UnsafeCell::new(Records {
                        slots: NonNull::slice_from_raw_parts(slots, width),
                        len: 0,
                    }))
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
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

    pub(in crate::port) fn drain(&self, replies: &mut Responses<'d>) {
        for index in 0..replies.capacity().get() {
            // SAFETY: this exclusive owner enumerates its own initialized lanes.
            let index = unsafe { depot::raw::Compact::from_raw(index) };
            while let Some(tag) =
                Responses::pop_tag(unsafe { depot::raw::Proof::new((&mut *replies, index)) })
            {
                if let Some(tag) = tag {
                    let lane =
                        Responses::lane(unsafe { depot::raw::Proof::new((&*replies, index)) });
                    replies::raw::release(tag.kind, lane);
                }
            }
        }
    }

    pub(crate) fn prepare(&self) -> Result<Writer<'_, 'd>, crate::Error> {
        let owner = self
            .owners
            .vacancies()
            .vacancy()
            .ok_or(crate::Error::GroupOwnerCapacity)?;
        let bytes = self
            .bytes
            .acquire()
            .ok_or(crate::Error::GroupRecordCapacity)?;
        // SAFETY: the tables have the same fixed extent. This exclusive byte slot owns its records.
        let records = unsafe { &mut *self.records.get_unchecked(bytes.index()).get() };
        records.len = 0;
        Ok(Writer(owner.reserve().begin(self.region.bind(Collector {
            limits: self.limits,
            active: Some(Active {
                records: NonNull::from(records),
                bytes,
            }),
        }))))
    }
}

impl Collector {
    fn usage(&self) -> usage::Usage {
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
        // SAFETY: the writable span excludes another user of its exact record table entry.
        let records = unsafe { active.records.as_mut() };
        let bytes = &mut active.bytes;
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
        Ok(())
    }

    pub(crate) fn resolve(&mut self, position: Position) -> Option<replies::GroupServer> {
        let records = self.active.as_ref()?.records;
        // SAFETY: the record capacity is nonzero. Unknown identifies the first diagnostic,
        // and writing its field through the slot pointer neither reads nor publishes a record.
        let first = unsafe { records.as_ref() }.slots.cast::<Record>().as_ptr();
        unsafe { (&raw mut (*first).position).write(position) };
        Some(replies::GroupServer)
    }

    /// # Safety
    /// The observer and its outstanding diagnostic credit must belong to this exact lane.
    pub(crate) unsafe fn snapshot<'a, 'd>(
        token: &mut region::Token<region::Identity<'d, 1>>,
        owner: Owner<'a, 'd>,
        lane: Orders<'a, 'd>,
    ) -> Ledger<'a> {
        let state = token.borrow_mut(&owner.0);
        let Some(active) = state.active.take() else {
            return Ledger::empty();
        };
        let usage = state.usage();
        // SAFETY: taking active consumes this group's unchanged reservation on this original lane.
        unsafe { lane.release(usage) };
        // SAFETY: the observer borrows this Access for 'a; its frozen span keeps this entry immutable.
        let records = unsafe { active.records.as_ref() };
        if records.len == 0 {
            return Ledger::empty();
        }
        Ledger {
            inner: Some(Retained {
                records,
                bytes: active.bytes.freeze(),
            }),
        }
    }

    /// # Safety
    /// This lane must own the reservation paired with the releasing observer or Sync tag.
    pub(crate) unsafe fn release<'a, 'd>(owner: Owner<'a, 'd>, lane: Orders<'a, 'd>) {
        let Some(mut owner) = owner.0.into_unique() else {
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
            _ => None,
        }
    }
}
