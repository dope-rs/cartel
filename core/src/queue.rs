//! Fair, region-owned request queues and their affine transfer guards.

use dope::{
    core::driver::{route::KeyTag, schedule::app},
    manifold::{
        client::app::request,
        network::conn::egress::{self, NonEmpty, Weight, reserve::exact},
    },
    net::link::egress::data,
};
use dope_fiber::task::wait;
use o3::{
    base::cell::region,
    depot::queue::pool::fair,
    mem::{credit::fair::Cause, slot},
};
use std::{mem::size_of, num::NonZero, task::Poll};

/// The request and reply lane extents differ at binding admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mismatch {
    pub expected: NonZero<u32>,
    pub actual: NonZero<u32>,
}

pub struct Reservation<'lane, 'd, T, W>(fair::raw::Permit<'lane, 'd, NonEmpty<T>, W>);

impl<'q, 'd, T> From<fair::raw::Permit<'q, 'd, NonEmpty<T>>> for Reservation<'q, 'd, T, ()> {
    fn from(permit: fair::raw::Permit<'q, 'd, NonEmpty<T>>) -> Self {
        Self(permit)
    }
}

impl<'d, T, W: Weight> Reservation<'_, 'd, T, W> {
    pub fn push(self, token: &mut region::Token<region::Identity<'d>>, item: NonEmpty<T>) {
        if let Some(total) = self.0.state_mut(token).counter() {
            *total = total.wrapping_add(item.geometry().wire().into_nonzero().get() as usize);
        }
        self.0.insert::<false, 0>(token, item);
    }

    fn refund(self, token: &mut region::Token<region::Identity<'d>>, item: &NonEmpty<T>) {
        self.0.state_mut(token).refund(item.geometry().wire());
    }
}

impl<'d, T> Reservation<'_, 'd, T, ()> {
    pub fn push_first<R>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        input: slot::Occupied<'_, (NonEmpty<T>, R), (), slot::Tagged>,
    ) -> R {
        let ((frame, rest), _) = input.take();
        self.0.insert::<false, 0>(token, frame);
        rest
    }
}

pub struct Lane<'a, 'd, T, W = usize>(fair::raw::Binding<'a, 'd, NonEmpty<T>, W>);

impl<'a, 'd, T, W> From<fair::raw::Binding<'a, 'd, NonEmpty<T>, W>> for Lane<'a, 'd, T, W> {
    fn from(binding: fair::raw::Binding<'a, 'd, NonEmpty<T>, W>) -> Self {
        Self(binding)
    }
}

impl<T, W> Copy for Lane<'_, '_, T, W> {}

impl<T, W> Clone for Lane<'_, '_, T, W> {
    fn clone(&self) -> Self {
        *self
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
        T: Unpin + data::Payload<'d>,
    {
        requests.drain_from(self.0)
    }
}

const _: [(); 1] = [(); (usize::BITS >= u32::BITS) as usize];
const _: [(); size_of::<fair::Lanes<'_, NonEmpty<u64>, usize>>()] = [(); 5 * size_of::<usize>()];
const _: [(); size_of::<Lane<'_, '_, u64>>()] = [(); 2 * size_of::<usize>()];
