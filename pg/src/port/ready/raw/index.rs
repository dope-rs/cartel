use crate::port::{
    Row,
    ready::{self, Policy},
    sessions::peers::Slot,
};
use dope::core::{
    driver::{
        self,
        route::{self, table::conn::Capacity},
        schedule::app::Work,
    },
    executor::task::wait::WakeStatus,
};
use o3::{
    alloc,
    base::{marker::ThreadBound, num::bounded},
    depot::queue::links,
};
use std::{
    alloc::Layout,
    cell, marker,
    mem::needs_drop,
    num::NonZero,
    ptr::{self, NonNull},
    slice,
};

pub(crate) struct Index<'d, const ID: u8, P: Policy> {
    slots: NonNull<Row<'d, ID>>,
    layout: Layout,
    pub(super) driver: driver::Reference<'d>,
    pub(in crate::port) transactions: links::raw::Cycle,
    pub(in crate::port) capacity: Capacity,
    pub(in crate::port) order: P::Order,
    pub(in crate::port) live: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    pub(in crate::port) blockers: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    thread: marker::PhantomData<ThreadBound>,
}

impl<const ID: u8> Index<'_, ID, ready::PickPolicy> {
    pub(crate) const fn policy(&self) -> &cell::Cell<ready::PickPolicy> {
        &self.order.mode[0]
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(in crate::port) fn try_new(
        plan: ready::Plan<P>,
        driver: driver::Reference<'d>,
    ) -> Result<Self, alloc::Error> {
        use o3::alloc::raw::LayoutExt as _;
        use o3::depot::raw::Word as _;
        use ready::raw::Order as _;
        let ptr = plan.allocation.try_allocate::<u8>()?;
        let count = plan.capacity.entries().get();
        let slots = ptr.cast::<Row<'d, ID>>();
        // SAFETY: values start at offset zero, followed by this policy's admitted arrays.
        // Slot and schedule initialization do not exit early or re-enter the owner.
        let order = unsafe { P::Order::install(ptr, plan.offsets) };
        for index in 0..count {
            unsafe {
                let position = links::Index::from_offset(index);
                slots
                    .add(index)
                    .write(Row::vacant(Slot::new(), position.raw(), u32::MAX));
                order.initialize(position);
            }
        }
        Ok(Self {
            slots,
            layout: plan.allocation,
            driver,
            transactions: links::raw::Cycle::new(),
            capacity: plan.capacity,
            order,
            live: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            blockers: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            thread: marker::PhantomData,
        })
    }

    pub(in crate::port) fn values(&self) -> &[Row<'d, ID>] {
        unsafe { slice::from_raw_parts(self.slots.as_ptr(), self.capacity.entries().get()) }
    }

    pub(in crate::port) fn flush(&self, work: Work<'_, 'd>) {
        if let Some(head) = self.transactions.first() {
            let rows = self.values();
            // SAFETY: the FIFO head belongs to these rows. Waking only schedules the task.
            unsafe {
                match rows.get_unchecked(head.get()).waiter.wake_one(work) {
                    WakeStatus::Complete => self.transactions.unlink::<true, 0>(rows, head),
                    WakeStatus::Pending => {
                        self.transactions.advance(rows, head);
                    }
                }
            }
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.live.get().into_usize()
    }

    pub(crate) fn all_ready(&self) -> bool {
        self.count() == self.capacity.entries().get()
    }

    pub(crate) fn blocking(&self) -> Option<NonZero<usize>> {
        NonZero::new(self.blockers.get().into_usize())
    }
}

impl<const ID: u8, P: Policy> Drop for Index<'_, ID, P> {
    fn drop(&mut self) {
        use o3::alloc::raw::LayoutExt as _;
        if needs_drop::<Row<'_, ID>>() {
            let values =
                ptr::slice_from_raw_parts_mut(self.slots.as_ptr(), self.capacity.entries().get());
            unsafe { values.drop_in_place() };
        }
        // SAFETY: the sealed order contains only pointer/bitmap/hook metadata with no drop effect.
        unsafe { self.layout.deallocate(self.slots) };
    }
}
