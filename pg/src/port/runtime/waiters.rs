use super::ready::{Entry, Policy};
use crate::port::{Instance, Port, pool::access};
use cartel_core::reply;
use dope::core::driver::{self, route::table::conn, schedule::app};
use dope::core::executor::task::{Context, wait};
use dope::{core::driver::route::KeyTag, manifold::client::conn::Id};
use o3::base::cell::region;
use o3::depot::queue::indexed::fifo::store;
use o3::{alloc, depot};
use std::{cell, pin};

pub(super) struct Table<'d, const ID: u8> {
    slots: store::Store<access::Transaction<'d, ID>, Registration<'d, ID>, 1, ()>,
    driver: driver::Reference<'d>,
}

#[derive(Default)]
struct Registration<'d, const ID: u8> {
    target: cell::Cell<Option<access::Transaction<'d, ID>>>,
    waiter: wait::Slot<'d>,
}

impl<'d, const ID: u8> Table<'d, ID> {
    pub(super) fn try_new(
        driver: driver::Reference<'d>,
        slots: conn::Capacity,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: store::Store::try_new(slots.entries().get())?,
            driver,
        })
    }

    pub(super) fn wake_all(&self) {
        for slot in self.slots.iter() {
            if let Some(target) = slot.state().target.get()
                && slot.get::<0>() != Some(target)
            {
                slot.push::<0>(target);
            }
        }
    }

    pub(super) fn flush(&self, work: app::Work<'_, 'd>) {
        let Some((slot, target)) = self.slots.queue::<0>().next() else {
            return;
        };
        let state = slot.state();
        if state.target.get() != Some(target) {
            return;
        }
        match state.waiter.wake_one(work) {
            wait::WakeStatus::Complete => state.target.set(None),
            wait::WakeStatus::Pending => slot.push::<0>(target),
        }
    }

    pub(super) fn is_pending(&self) -> bool {
        !self.slots.queue::<0>().is_empty()
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    fn transaction_slot(
        self,
    ) -> store::Entry<'a, access::Transaction<'d, ID>, Registration<'d, ID>, 1, ()> {
        let (core, index) = self.location();
        // SAFETY: this entry comes from core's ready index. Its FIFO initializes every
        // lane of the same fixed primary capacity and stays borrowed for the entry's lifetime.
        unsafe { depot::raw::Proof::new((&core.transactions.slots, index)) }.into()
    }

    pub(super) fn try_register(
        self,
        target: access::Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'a, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        let (core, _) = self.location();
        if !context.waker().belongs_to(core.transactions.driver) {
            return Err(wait::Error::Foreign);
        }
        let slot = self.transaction_slot();
        slot.state().waiter.try_register(waiter, context)?;
        slot.state().target.set(Some(target));
        Ok(())
    }

    pub(super) fn wake_tx(self, conn: Id<'d, KeyTag<ID>>, generation: access::Generation) {
        let slot = self.transaction_slot();
        let target = access::Transaction { conn, generation };
        if slot.get::<0>() != Some(target) {
            slot.push::<0>(target);
        }
        self.location().0.wake_ready();
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Step {
    Retire,
    Ready,
    Transaction,
    Notification,
    Admission,
    Frame,
}

impl Step {
    fn next(self) -> Self {
        match self {
            Self::Retire => Self::Ready,
            Self::Ready => Self::Transaction,
            Self::Transaction => Self::Notification,
            Self::Notification => Self::Admission,
            Self::Admission => Self::Frame,
            Self::Frame => Self::Retire,
        }
    }
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(crate) fn park(
        &self,
        work: app::Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.notify_frames();
        let shared = &self.shared;
        // Each source consumes at most one credit. Rotate only a short turn.
        if work.remaining() >= 6 {
            self.maintain(work, region);
            shared.ready_waiters.flush(work);
            shared.transactions.flush(work);
            shared.notifications.waiters.flush(work);
            shared.signals.egress.flush(work);
            shared.frame_waiters.flush(work);
            return;
        }
        let first = match work.remaining() {
            1..6 => {
                let first = shared.next.get();
                shared.next.set(first.next());
                first
            }
            _ => Step::Retire,
        };
        let mut step = first;
        loop {
            match step {
                Step::Retire => self.maintain(work, region),
                Step::Ready => shared.ready_waiters.flush(work),
                Step::Transaction => shared.transactions.flush(work),
                Step::Notification => shared.notifications.waiters.flush(work),
                Step::Admission => shared.signals.egress.flush(work),
                Step::Frame => shared.frame_waiters.flush(work),
            }
            step = step.next();
            if step == first {
                break;
            }
        }
    }

    fn notify_frames(&self) {
        if self.requests.available() != 0 {
            self.shared.frame_waiters.notify();
        }
    }

    pub(crate) fn progress(&self) -> std::ops::ControlFlow<()> {
        self.notify_frames();
        let shared = &self.shared;
        if matches!(self.responses.work(), reply::Work::Pending)
            || shared.ready_waiters.is_pending()
            || shared.transactions.is_pending()
            || shared.notifications.waiters.is_pending()
            || shared.signals.egress.is_pending()
            || shared.frame_waiters.is_pending()
        {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    }
}

impl<'d, const ID: u8, P: Policy> super::Shared<'d, ID, P> {
    pub(crate) fn wake_all(&self) {
        self.ready_waiters.notify();
        self.transactions.wake_all();
        self.notifications.waiters.notify();
        self.signals.egress.notify();
        self.frame_waiters.notify();
    }
}
