use crate::reply::{group, server};
use o3::buffer::{self, resident, storage, storage::alloc};
use o3::mem::credit;
use std::{num::NonZero, ops::Range};

/// The two validated notification fields in their original source.
#[must_use]
pub(crate) struct Fields<'input> {
    source: &'input [u8],
    fields: [[u32; 2]; 2],
    len: u32,
}

impl<'input> Fields<'input> {
    /// # Safety
    /// The ranges must be ordered, in bounds, valid UTF-8, and fit u32 in
    /// endpoints and total length within this unchanged source.
    pub(crate) unsafe fn new(source: &'input [u8], ranges: [Range<usize>; 2]) -> Self {
        let mut len = 0u32;
        let fields = ranges.map(|range| {
            let start = range.start as u32;
            let end = range.end as u32;
            len = len.wrapping_add(end.wrapping_sub(start));
            [start, end]
        });
        Self {
            source,
            fields,
            len,
        }
    }

    pub(super) fn channel_len(&self) -> u32 {
        let [start, end] = self.fields[0];
        end.wrapping_sub(start)
    }

    pub(crate) fn retained_len(&self) -> usize {
        self.len as usize
    }

    pub(super) fn try_compact<'d>(
        self,
        budget: &resident::Budget<'d>,
    ) -> Result<storage::Str<resident::Exact<'d>>, alloc::Error<credit::Error>> {
        let owner = match NonZero::new(self.len) {
            None => resident::Exact::new(),
            Some(capacity) => {
                let slices = self.fields.map(|[start, end]| {
                    // SAFETY: construction binds both complete ranges to this unchanged source.
                    unsafe { self.source.get_unchecked(start as usize..end as usize) }
                });
                // SAFETY: the stored capacity is the exact sum of these validated spans.
                let slices = unsafe { buffer::raw::Slices::new(capacity, slices) };
                slices.try_copy(budget)?
            }
        };
        // SAFETY: concatenating the complete admitted UTF-8 fields preserves UTF-8.
        Ok(unsafe { buffer::raw::Source::into_str(owner) })
    }
}

const _: () = assert!(size_of::<Fields<'_>>() == 5 * size_of::<usize>());

pub(super) fn group_fields(payload: &[u8], record: group::Record) -> server::Fields<'_> {
    // SAFETY: group admission reserves the aggregate owner; record publication
    // follows the complete copy of one parsed diagnostic into this exact range.
    let payload = unsafe { payload.get_unchecked(record.start as usize..record.end as usize) };
    // SAFETY: the immutable ledger retains the complete validated source bytes.
    unsafe { server::Fields::from_valid(payload) }
}

/// Replays unchanged numeric bytes retained by Number, with every digit and
/// multiply/add already checked by parsing.
pub(super) fn number(value: server::Number<'_>) -> NonZero<u32> {
    let mut number = 0u32;
    for byte in value.bytes() {
        number = number * 10 + u32::from(byte - b'0');
    }
    // SAFETY: numeric admission rejects empty fields and a zero result.
    unsafe { NonZero::new_unchecked(number) }
}
