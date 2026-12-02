//! Retained diagnostics from one explicitly synchronized command group.

use std::{mem::MaybeUninit, num::NonZero, ptr::NonNull, slice};

use o3::{buffer::storage, depot::arena::pool};

use crate::api::results::group::{Diagnostic, Position};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Record {
    pub(crate) position: Position,
    pub(crate) start: u32,
    pub(crate) end: u32,
}

/// One exclusively borrowed backing with its published diagnostic prefix.
#[derive(Debug)]
pub(crate) struct Records {
    slots: NonNull<[MaybeUninit<Record>]>,
    len: usize,
    unknown: Option<NonZero<usize>>,
}

/// The admitted next record and its sole publication authority.
pub(crate) struct Vacant<'a> {
    slot: &'a mut MaybeUninit<Record>,
    len: &'a mut usize,
    unknown: &'a mut Option<NonZero<usize>>,
}

impl Records {
    pub(crate) unsafe fn new(slots: NonNull<[MaybeUninit<Record>]>) -> Self {
        Self {
            slots,
            len: 0,
            unknown: None,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.len = 0;
        self.unknown = None;
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn as_slice(&self) -> &[Record] {
        // SAFETY: only an admitted vacancy can extend this same backing's
        // published prefix, and it writes the complete record before extending.
        unsafe {
            slice::from_raw_parts(
                self.slots.as_ptr().cast::<MaybeUninit<Record>>().cast(),
                self.len,
            )
        }
    }

    pub(crate) fn vacancy(&mut self) -> Option<Vacant<'_>> {
        Some(Vacant {
            slot: unsafe { self.slots.as_mut() }.get_mut(self.len)?,
            len: &mut self.len,
            unknown: &mut self.unknown,
        })
    }

    pub(crate) fn resolve(&mut self, position: Position) -> bool {
        let Some(index) = self.unknown.take() else {
            return false;
        };
        let index = index.get() - 1;
        // SAFETY: commit alone records this prefix length, after writing this exact
        // backing's next record. No operation removes records before clear,
        // which clears the unknown position along with the published length.
        unsafe {
            self.slots
                .as_mut()
                .get_unchecked_mut(index)
                .assume_init_mut()
        }
        .position = position;
        true
    }
}

impl Vacant<'_> {
    pub(crate) fn commit(self, record: Record) {
        self.slot.write(record);
        *self.len += 1;
        if record.position == Position::Unknown {
            *self.unknown = NonZero::new(*self.len);
        }
    }
}

const _: [(); size_of::<Records>()] = [(); 4 * size_of::<usize>()];

const _: [(); size_of::<Record>()] = [(); size_of::<Position>() + 2 * size_of::<u32>()];

/// An immutable snapshot of the diagnostics observed before group completion.
///
/// Its storage remains independent of the query and transaction borrow. A
/// timed-out group's later protocol drain cannot change this snapshot.
pub struct Ledger<'r> {
    pub(crate) inner: Option<Retained<'r>>,
}

pub(crate) struct Retained<'r> {
    pub(crate) records: pool::raw::Unique<'r, Records>,
    pub(crate) bytes: storage::Shared,
}

impl Ledger<'_> {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }
}

pub struct Iter<'a> {
    pub(crate) records: slice::Iter<'a, Record>,
    pub(crate) bytes: &'a [u8],
}

impl Ledger<'_> {
    pub fn iter(&self) -> Iter<'_> {
        match &self.inner {
            None => Iter {
                records: [].iter(),
                bytes: &[],
            },
            Some(retained) => {
                let records = retained.records.get().get_ref();
                Iter {
                    records: records.as_slice().iter(),
                    bytes: retained.bytes.as_ref(),
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        self.inner
            .as_ref()
            .map_or(0, |retained| retained.records.get().get_ref().len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'a> Iterator for Iter<'a> {
    type Item = Diagnostic<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let record = *self.records.next()?;
        Some(Diagnostic {
            position: record.position,
            fields: super::raw::group_fields(self.bytes, record),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.records.size_hint()
    }
}

impl ExactSizeIterator for Iter<'_> {}
