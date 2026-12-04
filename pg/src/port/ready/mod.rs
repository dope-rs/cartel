pub mod entries;
pub mod targets;
use crate::{api::traits::Sealed, port::sessions::peers::Slot};
use cartel_core::reply::layout::Layout;
use dope::core::driver::route::table::conn::Capacity;
use std::alloc;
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
pub struct LeastLoad;

pub trait Policy: Sealed + Copy {
    #[doc(hidden)]
    type Order: raw::Order;
}

impl Sealed for RoundRobin {}
impl Sealed for LeastLoad {}

impl Policy for RoundRobin {
    type Order = raw::Round;
}

impl Policy for LeastLoad {
    type Order = raw::Buckets;
}

pub(crate) struct Plan<P: Policy = RoundRobin> {
    pub(in crate::port) capacity: Capacity,
    pub(in crate::port) allocation: alloc::Layout,
    pub(in crate::port) offsets: <P::Order as raw::Order>::Layout,
}

impl<P: Policy> Copy for Plan<P> {}

impl<P: Policy> Clone for Plan<P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P: Policy> Plan<P> {
    pub(crate) fn new(capacity: Capacity, replies: Layout) -> Result<Self, Error> {
        use raw::Order as _;
        let slots = capacity.entries().get();
        let values = layout::array::<Slot<'_, 0>>(slots, Part::Values)?;
        let (alloc, offsets) = P::Order::layout(values, slots, replies)?;
        Ok(Self {
            capacity,
            allocation: alloc.pad_to_align(),
            offsets,
        })
    }

    pub(crate) const fn bytes(self) -> usize {
        self.allocation.size()
    }
}
