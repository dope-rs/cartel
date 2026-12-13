use crate::port::{
    Row,
    ready::{self, Policy, targets::Generation},
    sessions::{
        Signals,
        peers::{Kind, Ready, Slot},
    },
};
use dope::core::driver::{self, schedule::app::Work};
use dope_fiber::task::wait::WakeStatus;
use o3::{
    alloc,
    depot::queue::{links, round},
};
use std::{cell::Cell, num::NonZero, ops::ControlFlow};

pub(crate) struct State<'d, const ID: u8, P: Policy> {
    pub(super) driver: driver::Reference<'d>,
    pub(crate) signals: Signals<'d, ID>,
    pub(super) mode: P::Mode,
    pub(super) live: Cell<u32>,
    pub(super) blockers: Cell<u32>,
}

pub(crate) struct Index<'d, const ID: u8, P: Policy> {
    pub(super) table: round::Table<Slot<'d, ID>, P::Order, State<'d, ID, P>>,
}

impl<const ID: u8> Index<'_, ID, ready::PickPolicy> {
    pub(crate) const fn policy(&self) -> &Cell<ready::PickPolicy> {
        &self.table.state().mode[0]
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(in crate::port) fn try_new(
        plan: ready::Plan<P>,
        driver: driver::Reference<'d>,
        signals: Signals<'d, ID>,
        scope: &links::raw::Scope<'d, crate::Path<ID>>,
    ) -> Result<Self, alloc::Error> {
        let mut fill = plan.allocation.try_allocate(State {
            driver,
            signals,
            mode: P::Mode::default(),
            live: Cell::new(0),
            blockers: Cell::new(0),
        })?;
        let mut index = 0;
        loop {
            fill = match fill.next() {
                ControlFlow::Continue(slot) => {
                    let key = scope.get(index).ok_or(alloc::Error::Overflow)?;
                    index += 1;
                    slot.insert(Slot::new(key))
                }
                ControlFlow::Break(table) => return Ok(Self { table }),
            };
        }
    }

    pub(in crate::port) fn values(&self) -> &[Row<'d, ID>] {
        self.table.values()
    }

    pub(in crate::port) fn state(&self) -> &State<'d, ID, P> {
        self.table.state()
    }

    pub(in crate::port) fn has_waiters(&self) -> bool {
        self.table.has_pending()
    }

    pub(in crate::port) fn flush(&self, work: Work<'_, 'd>) {
        if let Some(head) = self.table.pending() {
            let status = head.row().waiter.wake_one(work);
            head.finish(matches!(status, WakeStatus::Pending));
        }
    }

    pub(in crate::port) fn finalize(&self, held: Ready<'_, 'd, ID, Generation>) {
        held.slot.set_access(Kind::Finalizing, false);
        let blockers = &self.state().blockers;
        blockers.set(blockers.get() - 1);
    }

    pub(crate) fn count(&self) -> usize {
        self.state().live.get() as usize
    }

    pub(crate) fn all_ready(&self) -> bool {
        self.count() == self.values().len()
    }

    pub(crate) fn blocking(&self) -> Option<NonZero<usize>> {
        NonZero::new(self.state().blockers.get() as usize)
    }
}
