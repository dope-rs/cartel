use std::{mem, num::NonZero, ptr::NonNull};

use cartel_core::reply;
use o3::{
    alloc::{self, array},
    depot::{self, capacity::Physical},
};

use crate::client;

/// Owns a fixed lane allocation and the lowest occupied payload within it.
/// No operation lends its backing or replaces it while the cache is retained.
/// Payload pointer order is the physical order in this nonzero-sized lane array.
pub(super) struct Failures<'d, const ID: u8> {
    lanes: array::raw::Block<Option<client::Failure<'d>>, NonZero<u32>>,
    first: Option<NonNull<client::Failure<'d>>>,
}

impl<'d, const ID: u8> Failures<'d, ID> {
    fn allocation(&mut self) -> NonNull<client::Failure<'d>> {
        // SAFETY: array::raw::Block retains its original nonnull allocation pointer. The
        // pointer is used only to retain that allocation's provenance while
        // selecting the address of an occupied payload in the same backing.
        unsafe { NonNull::new_unchecked(self.lanes.as_mut_ptr().cast()) }
    }

    pub(super) fn try_new(capacity: NonZero<u32>) -> Result<Self, alloc::Error> {
        Ok(Self {
            lanes: array::raw::Block::try_new(capacity, ())?.repeat_with(|| None),
            first: None,
        })
    }

    pub(super) fn cause(&self) -> Option<crate::Error<'d, ID>> {
        self.first.map(|first| {
            // SAFETY: record derives this pointer from an occupied payload in
            // this fixed allocation. clear invalidates it before moving that
            // payload; the immutable owner borrow excludes every mutation.
            client::Failure::from(unsafe { first.as_ref() }).into()
        })
    }

    pub(super) fn for_replies(&self, index: reply::raw::LaneIndex) -> Option<client::Failure<'d>> {
        let cause = self.lanes.get(index.get())?.as_ref()?;
        match cause {
            client::Failure::Handshake(_) => None,
            cause => Some(client::Failure::from(cause)),
        }
    }

    pub(super) fn clear(
        physical: depot::raw::Proof<(&mut Self, reply::raw::LaneIndex), Physical>,
    ) -> Option<client::Failure<'d>> {
        let (owner, index) = physical.into_inner();
        let base = owner.allocation();
        // SAFETY: the same Port supplies this initialized array and its admitted index.
        let slot = unsafe { owner.lanes.get_unchecked_mut(index.get()) };
        let first = owner.first.is_some() && owner.first == slot.as_mut().map(NonNull::from);
        if first {
            owner.first = None;
        }
        let previous = slot.take();
        if first {
            owner.first = owner
                .lanes
                .iter_mut()
                .skip(index.get() + 1)
                .find_map(|slot| {
                    slot.as_mut()
                        .map(|value| base.with_addr(NonNull::from(value).addr()))
                });
        }
        previous
    }

    pub(super) fn record(
        physical: depot::raw::Proof<(&mut Self, reply::raw::LaneIndex), Physical>,
        failure: client::Failure<'d>,
    ) -> Option<client::Failure<'d>> {
        let (owner, index) = physical.into_inner();
        let base = owner.allocation();
        // SAFETY: the same Port supplies this initialized array and its admitted index.
        let slot = unsafe { owner.lanes.get_unchecked_mut(index.get()) };
        let previous = slot.take();
        let occupied = base.with_addr(NonNull::from(slot.insert(failure)).addr());
        owner.first = Some(owner.first.map_or(occupied, |first| {
            if first.as_ptr() < occupied.as_ptr() {
                first
            } else {
                occupied
            }
        }));
        previous
    }
}

const _: () = {
    assert!(mem::size_of::<Failures<'static, 0>>() == 3 * mem::size_of::<usize>());
};
