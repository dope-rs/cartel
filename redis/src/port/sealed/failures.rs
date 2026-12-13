use std::{mem, num::NonZero};

use o3::alloc::{self, array};

use crate::{client, port::Lane};

/// Owns a fixed lane allocation and the lowest occupied lane within it.
pub(in crate::port) struct Failures<'d, const ID: u8> {
    lanes: array::raw::Block<Option<client::Recorded<'d>>, NonZero<u32>>,
    first: Option<u32>,
}

impl<'d, const ID: u8> Failures<'d, ID> {
    pub(in crate::port) fn try_new(capacity: NonZero<u32>) -> Result<Self, alloc::Error> {
        Ok(Self {
            lanes: array::raw::Fill::new(array::raw::Block::try_new(capacity, ())?).blank(),
            first: None,
        })
    }

    pub(in crate::port) fn cause(&self) -> Option<crate::Error<'d, ID>> {
        Some(match self.lanes.get(self.first? as usize)?.as_ref()? {
            client::Recorded::Reply(cause) => cause.into(),
            client::Recorded::Handshake(error) => crate::Error::Handshake(error.observe()),
        })
    }

    pub(in crate::port) fn for_replies(
        &self,
        lane: Lane<'_, '_, 'd, ID>,
    ) -> Option<&client::Failure> {
        match self.lanes.get(lane.index().get())?.as_ref()? {
            client::Recorded::Reply(cause) => Some(cause),
            client::Recorded::Handshake(_) => None,
        }
    }

    pub(in crate::port) fn clear(&mut self, lane: Lane<'_, '_, 'd, ID>) {
        let Some(first) = self.first else { return };
        let index = lane.index().get();
        let Some((slot, tail)) = self.lanes.get_mut(index..).and_then(<[_]>::split_first_mut)
        else {
            return;
        };
        if first as usize == index {
            let next = tail.iter().position(Option::is_some);
            self.first = next.map(|offset| (index + 1 + offset) as u32);
        }
        *slot = None;
    }

    pub(in crate::port) fn record(
        &mut self,
        lane: Lane<'_, '_, 'd, ID>,
        failure: client::Recorded<'d>,
    ) {
        let index = lane.index().get();
        let Some(slot) = self.lanes.get_mut(index) else {
            return;
        };
        let previous = slot.replace(failure);
        self.first = Some(
            self.first
                .map_or(index as u32, |first| first.min(index as u32)),
        );
        drop(previous);
    }
}

const _: () = {
    assert!(mem::size_of::<Failures<'static, 0>>() == 3 * mem::size_of::<usize>());
};
