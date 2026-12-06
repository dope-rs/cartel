use crate::{
    queue::{Arena, Reservation},
    reply,
};
use dope::{
    core::{
        driver::{route::KeyTag, schedule::app},
        executor::task::wait,
    },
    manifold::{
        client::app::request,
        network::conn::egress::{self, Weight, reserve::exact},
    },
    net::link::egress::data,
};
use o3::{
    base::cell::region,
    depot::{self, queue::pool::fair},
    mem::credit::fair::Cause,
};

/// A zero-cost typed view of one [`Arena`] lane.
pub struct Lane<'a, 'd, T, W = usize> {
    pub(super) binding: fair::raw::Binding<'a, 'd, egress::NonEmpty<T>, W>,
}

impl<T, W> Copy for Lane<'_, '_, T, W> {}

impl<T, W> Clone for Lane<'_, '_, T, W> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'd, T, W> Lane<'a, 'd, T, W> {
    /// # Safety
    /// The index belongs to this arena's admitted connection lanes.
    pub unsafe fn from_index(arena: &'a Arena<'d, T, W>, index: reply::raw::LaneIndex) -> Self {
        // SAFETY: admission bounds the physical slot in this exact backing.
        let source = unsafe { depot::raw::Proof::new((&arena.items, index.get())) };
        Self {
            binding: fair::raw::Binding::from_source(source),
        }
    }
}

impl<'d, T> Lane<'_, 'd, T> {
    pub fn weight(self, token: &region::Token<region::Identity<'d>>) -> usize {
        *self.binding.view(token).state().value()
    }
}

impl<'lane, 'd, T, W: Weight> Lane<'lane, 'd, T, W> {
    pub fn is_empty(self, token: &region::Token<region::Identity<'d>>) -> bool {
        self.binding.view(token).is_empty()
    }

    pub fn reserve(self) -> Result<Reservation<'lane, 'd, T, W>, Cause<usize>> {
        self.binding.reserve().map(Reservation)
    }

    pub fn pop_front(
        self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<egress::NonEmpty<T>> {
        let (item, permit) = self.binding.take_front(token)?;
        permit.state_mut(token).refund(item.geometry().wire());
        Some(item)
    }

    pub fn clear(
        self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
        ready: &wait::Notifier<'d>,
    ) -> egress::Cleared {
        let mut released = false;
        let cleared = loop {
            let Some(lease) = work.lease() else {
                break if self.is_empty(token) {
                    egress::Cleared::Done
                } else {
                    egress::Cleared::Retry
                };
            };
            let Some(item) = self.pop_front(token) else {
                break egress::Cleared::Done;
            };
            drop(lease.commit());
            drop(item);
            released = true;
        };
        if released {
            ready.notify();
        }
        cleared
    }

    /// Reports whether any source credit was released, including before a later rejection.
    pub fn drain<const ID: u8>(
        self,
        requests: &mut request::Requests<'_, '_, 'd, T, KeyTag<ID>>,
    ) -> (bool, Result<(), exact::Failure>)
    where
        T: Unpin + data::raw::Payload<'d>,
    {
        requests.drain_from(self.binding)
    }
}
