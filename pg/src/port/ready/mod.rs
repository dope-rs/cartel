pub mod targets;
use crate::{
    api::traits::Sealed,
    port::{Row, sessions::peers::Slot},
};
use cartel_core::reply::layout::Layout;
use dope::core::driver::route::table::conn::Capacity;
use o3::depot::queue::round;
use std::{cell::Cell, num::NonZero};
pub mod queue;

#[derive(Clone, Copy, Debug)]
pub struct RoundRobin;
/// Selects an eligible connection with the fewest reply orders plus
/// pending Sync boundaries, including the boundary of an open pipeline.
#[derive(Clone, Copy, Debug)]
pub struct LeastLoad;

/// Selection for a pool whose policy can change while it is serving requests.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PickPolicy {
    #[default]
    RoundRobin,
    LeastInflight,
}

pub trait Policy: Sealed + Copy {
    #[doc(hidden)]
    type Order: round::Policy;
    type Mode: Default + AsRef<[Cell<PickPolicy>]>;
}

impl Sealed for RoundRobin {}
impl Sealed for LeastLoad {}
impl Sealed for PickPolicy {}

impl Policy for RoundRobin {
    type Order = round::Rotation;
    type Mode = [Cell<PickPolicy>; 0];
}

impl Policy for LeastLoad {
    type Order = round::Priority;
    type Mode = [Cell<PickPolicy>; 0];
}

impl Policy for PickPolicy {
    type Order = round::Dual;
    type Mode = [Cell<PickPolicy>; 1];
}

#[derive(Clone, Copy)]
pub(crate) struct Plan<P: Policy = RoundRobin> {
    pub(in crate::port) capacity: Capacity,
    pub(in crate::port) allocation:
        round::Plan<P::Order, { size_of::<Row<'_, 0>>() }, { align_of::<Row<'_, 0>>() }>,
}

impl<P: Policy> Plan<P> {
    pub(crate) fn new(capacity: Capacity, replies: Layout) -> Result<Self, round::Error> {
        let count = capacity.count();
        let buckets = if count.get() == 1 {
            NonZero::<u32>::MIN
        } else {
            replies.order_limit().saturating_add(3)
        };
        Ok(Self {
            capacity,
            allocation: round::Plan::try_new::<Slot<'_, 0>>(count, buckets)?,
        })
    }
}
