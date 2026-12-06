use std::{mem, num::NonZero, ptr::NonNull};

use o3::alloc::{self, array};

use crate::{client, port::Lane};

/// Owns a fixed lane allocation and the lowest occupied payload within it.
/// No operation lends its backing or replaces it while the cache is retained.
/// Payload pointer order is the physical order in this nonzero-sized lane array.
pub(in crate::port) struct Failures<'d, const ID: u8> {
    lanes: array::raw::Block<Option<client::Recorded<'d>>, NonZero<u32>>,
    first: Option<NonNull<client::Recorded<'d>>>,
}

impl<'d, const ID: u8> Failures<'d, ID> {
    fn allocation(&mut self) -> NonNull<client::Recorded<'d>> {
        // SAFETY: array::raw::Block retains its original nonnull allocation pointer. The
        // pointer is used only to retain that allocation's provenance while
        // selecting the address of an occupied payload in the same backing.
        unsafe { NonNull::new_unchecked(self.lanes.as_mut_ptr().cast()) }
    }

    pub(in crate::port) fn try_new(capacity: NonZero<u32>) -> Result<Self, alloc::Error> {
        Ok(Self {
            lanes: array::raw::Block::try_new(capacity, ())?.repeat_with(|| None),
            first: None,
        })
    }

    pub(in crate::port) fn cause(&self) -> Option<crate::Error<'d, ID>> {
        self.first.map(|first| {
            // SAFETY: record derives this pointer from an occupied payload in
            // this fixed allocation. clear invalidates it before moving that
            // payload; the immutable owner borrow excludes every mutation.
            match unsafe { first.as_ref() } {
                client::Recorded::Reply(cause) => cause.into(),
                client::Recorded::Handshake(error) => crate::Error::Handshake(error.observe()),
            }
        })
    }

    pub(in crate::port) fn for_replies(&self, lane: Lane<'_, '_, 'd>) -> Option<&client::Failure> {
        // SAFETY: the response lane was admitted in the port that allocated this table.
        let cause = unsafe { self.lanes.get_unchecked(lane.index().get()) }.as_ref()?;
        match cause {
            client::Recorded::Reply(cause) => Some(cause),
            client::Recorded::Handshake(_) => None,
        }
    }

    pub(in crate::port) fn clear(&mut self, lane: Lane<'_, '_, 'd>) {
        let Some(first) = self.first else { return };
        let index = lane.index().get();
        let base = self.allocation();
        // SAFETY: the same port supplies the admitted response lane and this fixed table.
        let (prefix, tail) = unsafe { self.lanes.split_at_mut_unchecked(index + 1) };
        // SAFETY: index is the last element of the admitted prefix.
        let slot = unsafe { prefix.get_unchecked_mut(index) };
        if slot.as_mut().map(NonNull::from) == Some(first) {
            self.first = tail.iter_mut().find_map(|slot| {
                slot.as_mut()
                    .map(|value| base.with_addr(NonNull::from(value).addr()))
            });
        }
        *slot = None;
    }

    pub(in crate::port) fn record(
        &mut self,
        lane: Lane<'_, '_, 'd>,
        failure: client::Recorded<'d>,
    ) {
        let base = self.allocation();
        // SAFETY: closing returned this port's admitted response lane.
        let slot = unsafe { self.lanes.get_unchecked_mut(lane.index().get()) };
        let previous = slot.take();
        let occupied = base.with_addr(NonNull::from(slot.insert(failure)).addr());
        self.first = Some(self.first.map_or(occupied, |first| first.min(occupied)));
        drop(previous);
    }
}

const _: () = {
    assert!(mem::size_of::<Failures<'static, 0>>() == 3 * mem::size_of::<usize>());
};
