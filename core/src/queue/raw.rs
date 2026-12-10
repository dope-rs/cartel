use crate::{queue::Arena, reply};
use dope::{
    core::{
        driver::{route::KeyTag, schedule::app},
        executor::task::wait,
    },
    manifold::{
        client::app::request,
        network::conn::egress::{self, NonEmpty, Weight, reserve::exact},
    },
    net::link::egress::data,
};
use o3::{
    base::cell::region,
    depot::{self, queue::pool::fair},
    mem::{self, credit::fair::Cause, slot},
};
use std::{mem::MaybeUninit, ptr, task::Poll};

pub struct Reservation<'lane, 'd, T, W>(fair::raw::Permit<'lane, 'd, NonEmpty<T>, W>);

impl<'q, 'd, T> From<fair::raw::Permit<'q, 'd, NonEmpty<T>>> for Reservation<'q, 'd, T, ()> {
    fn from(permit: fair::raw::Permit<'q, 'd, NonEmpty<T>>) -> Self {
        Self(permit)
    }
}

impl<'d, T, W: Weight> Reservation<'_, 'd, T, W> {
    pub fn push(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        item: NonEmpty<impl mem::raw::Convert<T>>,
    ) {
        if let Some(total) = self.0.state_mut(token).counter() {
            *total = total.wrapping_add(item.geometry().wire().into_nonzero().get() as usize);
        }
        self.0.insert::<false, 1>(token, item);
    }

    fn refund(self, token: &mut region::Token<region::Identity<'d>>, item: &NonEmpty<T>) {
        self.0.state_mut(token).refund(item.geometry().wire());
    }
}

impl<'d, T> Reservation<'_, 'd, T, ()> {
    pub fn push_first<R>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        mut input: mem::raw::Occupied<'_, (NonEmpty<T>, R)>,
    ) -> R {
        let pair = ptr::from_mut(input.get_mut()).cast::<MaybeUninit<(NonEmpty<T>, R)>>();
        // SAFETY: the exclusive initialized pair transfers both destruction rights here.
        // The frame stays in the original input until the fair pool claims its final node.
        let (frame, rest) = unsafe { slot::raw::Vacant::new(&mut *pair).assume_init() }.split();
        self.0.insert::<false, 0>(token, frame);
        let rest = rest.into_inner();
        // SAFETY: both fields have moved. Clearing the original option drops neither.
        drop(unsafe { input.into_uninit() });
        rest
    }
}

/// A zero-cost typed view of one [`Arena`] lane.
pub struct Lane<'a, 'd, T, W = usize>(pub(super) fair::raw::Binding<'a, 'd, NonEmpty<T>, W>);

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
        let source = unsafe { depot::raw::Proof::new((&arena.0, index.get())) };
        Self(fair::raw::Binding::from_source(source))
    }
}

impl<'d, T> Lane<'_, 'd, T> {
    pub fn weight(self, token: &region::Token<region::Identity<'d>>) -> usize {
        *self.0.view(token).state().value()
    }
}

impl<'lane, 'd, T, W: Weight> Lane<'lane, 'd, T, W> {
    pub fn is_empty(self, token: &region::Token<region::Identity<'d>>) -> bool {
        self.0.view(token).is_empty()
    }

    pub fn reserve(self) -> Result<Reservation<'lane, 'd, T, W>, Cause<usize>> {
        self.0.reserve().map(Reservation)
    }

    pub fn pop_front(self, token: &mut region::Token<region::Identity<'d>>) -> Option<NonEmpty<T>> {
        let (item, permit) = self.0.take_front(token)?;
        Reservation(permit).refund(token, &item);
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
            let Some(head) = self.0.front_entry(token) else {
                break egress::Cleared::Done;
            };
            if work.permit().is_none() {
                break egress::Cleared::Retry;
            }
            let (item, permit) = head.take();
            Reservation(permit).refund(token, &item);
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
    ) -> (bool, Result<Poll<()>, exact::Failure>)
    where
        T: Unpin + data::raw::Payload<'d>,
    {
        requests.drain_from(self.0)
    }
}
