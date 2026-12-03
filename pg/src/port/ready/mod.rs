use crate::port::Slot;
use cartel_core::reply;
use dope::core::driver::route::table::conn::Capacity;
use std::alloc::Layout;
pub(crate) mod layout;
pub mod raw;

use std::alloc::LayoutError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Part {
    Values,
    Nodes,
    Heads,
    Words,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Error {
    Array {
        part: Part,
        len: usize,
        source: LayoutError,
    },
    Join {
        part: Part,
        source: LayoutError,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct RoundRobin;
/// Selects an eligible connection with the fewest reply orders plus
/// pending Sync boundaries, including the boundary of an open pipeline.
#[derive(Clone, Copy, Debug)]
pub struct LeastInflight;

pub trait Policy: sealed::Seal + Copy + 'static {
    #[doc(hidden)]
    type Order: raw::Order;
}

mod sealed;

impl sealed::Seal for RoundRobin {}
impl sealed::Seal for LeastInflight {}

impl Policy for RoundRobin {
    type Order = raw::round::Round;
}

impl Policy for LeastInflight {
    type Order = raw::buckets::Buckets;
}

pub(crate) struct Plan<P: Policy = RoundRobin> {
    pub(in crate::port) capacity: Capacity,
    pub(in crate::port) allocation: Layout,
    pub(in crate::port) offsets: <P::Order as raw::Order>::Layout,
}

impl<P: Policy> Copy for Plan<P> {}

impl<P: Policy> Clone for Plan<P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P: Policy> Plan<P> {
    pub(crate) fn new(capacity: Capacity, replies: reply::layout::Layout) -> Result<Self, Error> {
        use crate::port::ready::raw::Order as _;
        let slots = capacity.entries().get();
        let values = layout::array::<Slot<'_, 0>>(slots, Part::Values)?;
        let (allocation, offsets) = P::Order::layout(values, slots, replies)?;
        Ok(Self {
            capacity,
            allocation: allocation.pad_to_align(),
            offsets,
        })
    }

    pub(crate) const fn bytes(self) -> usize {
        self.allocation.size()
    }
}
