//! Fair, region-owned request queues and their affine transfer guards.

pub mod raw;

use dope::manifold::network::conn::egress::{self, Weight};
use o3::{alloc, base::cell::region, depot::queue::pool::fair};
use std::{mem::size_of, num::NonZero};

/// Region-owned fixed storage shared fairly by a fixed number of FIFO lanes.
#[repr(transparent)]
pub struct Arena<'d, T, W = usize>(fair::Lanes<'d, egress::NonEmpty<T>, W>);

impl<'d, T> AsRef<fair::Lanes<'d, egress::NonEmpty<T>>> for Arena<'d, T, ()> {
    fn as_ref(&self) -> &fair::Lanes<'d, egress::NonEmpty<T>> {
        &self.0
    }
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
        fair::Lanes::try_new(config, token).map(Self)
    }

    pub fn lane(&self, index: usize) -> Option<raw::Lane<'_, 'd, T, W>> {
        self.0.bind(index).map(raw::Lane)
    }

    pub fn try_bind(self, expected: NonZero<u32>) -> Result<Self, Mismatch> {
        let actual = self.0.capacity();
        if actual != expected {
            return Err(Mismatch { expected, actual });
        }
        Ok(self)
    }
}

const _: [(); 1] = [(); (usize::BITS >= u32::BITS) as usize];
const _: [(); size_of::<Arena<'_, u64>>()] = [(); 5 * size_of::<usize>()];
const _: [(); size_of::<raw::Lane<'_, '_, u64>>()] = [(); 2 * size_of::<usize>()];
