//! Fair, region-owned request queues and their affine transfer guards.

pub mod raw;

use crate::reply::recv::attach;
use dope::manifold::network::conn::egress::{self, Weight};
use o3::{
    alloc,
    base::cell::region,
    depot::queue::pool::fair,
    mem::{self, credit::fair::Cause, slot},
};
use std::{
    mem::{MaybeUninit, size_of},
    num::NonZero,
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
    pub actual: NonZero<u32>,
}

impl<'d, T, W: Weight> Arena<'d, T, W> {
    pub fn try_new(
        config: fair::Plan,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            items: fair::Lanes::try_new(config, token)?,
        })
    }

    pub fn lane(&self, index: usize) -> Option<raw::Lane<'_, 'd, T, W>> {
        Some(raw::Lane {
            binding: self.items.bind(index)?,
        })
    }

    pub fn try_bind(self, expected: NonZero<u32>) -> Result<Self, Mismatch> {
        let actual = self.items.capacity();
        if actual != expected {
            return Err(Mismatch { expected, actual });
        }
        Ok(self)
    }
}

pub struct Reservation<'lane, 'd, T, W>(fair::raw::Permit<'lane, 'd, egress::NonEmpty<T>, W>);

impl<'d, T, W: Weight> Reservation<'_, 'd, T, W> {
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
        egress::NonEmpty<B>: mem::raw::Convert<egress::NonEmpty<T>, BRANCH>,
    {
        if let Some(total) = self.0.state_mut(token).counter() {
            *total = total.wrapping_add(item.geometry().wire().into_nonzero().get() as usize);
        }
        self.0.insert::<false, BRANCH>(token, item.into_inner());
    }
}

const _: [(); 1] = [(); (usize::BITS >= u32::BITS) as usize];
const _: [(); size_of::<Arena<'_, u64>>()] = [(); 5 * size_of::<usize>()];
const _: [(); size_of::<raw::Lane<'_, '_, u64>>()] = [(); 2 * size_of::<usize>()];
