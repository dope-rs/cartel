//! Fair, region-owned request queues and their affine transfer guards.

use std::{
    mem::{MaybeUninit, size_of},
    num::NonZero,
};

use dope::{
    core::driver::{route::KeyTag, schedule::app},
    manifold::{
        client::app::request,
        network::connection::egress::{self, Weight, reserve::exact},
    },
    net::link::egress::data,
};

use crate::reply::{self, recv::attach};
use dope::core::executor::task::wait;
use o3::{
    alloc,
    base::cell::region,
    depot::{self, capacity, queue::pool::fair},
    mem::{credit::fair::Cause, slot},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Reply(attach::Error),
    Queue(Cause<usize>),
}

/// Region-owned fixed storage shared fairly by a fixed number of FIFO lanes.
#[repr(transparent)]
pub struct Arena<'d, T, W = usize> {
    items: fair::Lanes<'d, egress::NonEmpty<T>, W>,
}

/// The request and reply lane extents differ at binding admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mismatch {
    pub expected: NonZero<u32>,
    pub actual: usize,
}

/// A zero-cost typed view of one [`Arena`] lane.
pub struct Lane<'a, 'd, T, W = usize> {
    binding: fair::raw::Binding<'a, 'd, egress::NonEmpty<T>, W>,
}

impl<T, W: Weight> Copy for Lane<'_, '_, T, W> {}

impl<T, W: Weight> Clone for Lane<'_, '_, T, W> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'d, T: Unpin, W: Weight> Arena<'d, T, W> {
    pub fn try_new(
        config: fair::Plan,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            items: fair::Lanes::try_new(config, token)?,
        })
    }

    pub fn lane(&self, lane: usize) -> Option<Lane<'_, 'd, T, W>> {
        Some(Lane {
            binding: self.items.bind(lane)?,
        })
    }

    pub fn try_bind(self, expected: NonZero<u32>) -> Result<Self, Mismatch> {
        let actual = self.items.capacity();
        if actual != expected {
            return Err(Mismatch {
                expected,
                actual: actual.get() as usize,
            });
        }
        Ok(self)
    }
}

mod raw {
    use super::{Arena, Lane, Weight, capacity, depot, fair, reply};

    impl<'d, T: Unpin, W: Weight> Arena<'d, T, W> {
        pub fn from_source<'a>(
            source: depot::raw::Proof<(&'a Self, reply::LaneIndex), capacity::Physical>,
        ) -> Lane<'a, 'd, T, W> {
            let (arena, index) = source.into_inner();
            // SAFETY: the proof names this original queue and one of its admitted lanes.
            let source = unsafe { depot::raw::Proof::new((&arena.items, index.get())) };
            Lane {
                binding: fair::raw::Binding::from_source(source),
            }
        }
    }
}

pub struct Reservation<'lane, 'd, T, W>(fair::raw::Permit<'lane, 'd, egress::NonEmpty<T>, W>);

impl<'d, T, W: Weight> Reservation<'_, 'd, T, W> {
    #[inline]
    pub fn push(self, token: &mut region::Token<region::Identity<'d>>, item: egress::NonEmpty<T>) {
        self.push_from::<T, 0>(
            token,
            slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(item),
        );
    }

    pub fn push_from<B, const BRANCH: u8>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        item: slot::Occupied<'_, egress::NonEmpty<B>>,
    ) where
        egress::NonEmpty<B>: o3::mem::raw::Convert<egress::NonEmpty<T>, BRANCH>,
    {
        // The fair slot bounds the held sum. Only published frames carry wire weight.
        let held = self.0.state_mut(token);
        *held = held.add(W::of(item.geometry()));
        self.0.insert::<false, BRANCH>(token, item.into_inner());
    }
}

impl<'d, T: Unpin> Lane<'_, 'd, T> {
    pub fn weight(self, token: &region::Token<region::Identity<'d>>) -> usize {
        *self.binding.view(token).state().value()
    }
}

impl<'lane, 'd, T: Unpin, W: Weight> Lane<'lane, 'd, T, W> {
    pub fn is_empty(self, token: &region::Token<region::Identity<'d>>) -> bool {
        self.binding.view(token).is_empty()
    }

    pub fn reserve(self) -> Result<Reservation<'lane, 'd, T, W>, Cause<usize>> {
        self.binding.reserve().map(Reservation)
    }

    fn release(
        permit: fair::raw::Permit<'lane, 'd, egress::NonEmpty<T>, W>,
        token: &mut region::Token<region::Identity<'d>>,
        weight: W,
    ) {
        let held = permit.state_mut(token);
        *held = held.wrapping_sub(weight);
    }

    pub fn pop_front(
        self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<egress::NonEmpty<T>> {
        let (item, permit) = self.binding.take_front(token)?;
        Self::release(permit, token, W::of(item.geometry()));
        Some(item)
    }

    pub fn clear(
        self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
        available: &wait::Notifier<'d>,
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
            available.notify();
        }
        cleared
    }
}

impl<'lane, 'd, T: Unpin + data::raw::Payload<'d>, W: Weight> Lane<'lane, 'd, T, W> {
    /// Reports whether any source credit was released, including before a later rejection.
    pub fn drain<const ID: u8>(
        self,
        requests: &mut request::Requests<'_, '_, 'd, T, KeyTag<ID>>,
    ) -> (bool, Result<(), exact::Failure>) {
        requests.drain_from(self.binding)
    }
}

const _: [(); 1] = [(); (usize::BITS >= u32::BITS) as usize];
const _: [(); size_of::<Arena<'static, u64>>()] = [(); 5 * size_of::<usize>()];
const _: [(); size_of::<Lane<'static, 'static, u64>>()] = [(); 2 * size_of::<usize>()];
