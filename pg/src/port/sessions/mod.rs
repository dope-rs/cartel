pub mod peers;
mod sealed;
use crate::port::{
    Disposition, Row, config, notify,
    ready::{
        self,
        targets::{Finalizing, Transaction},
    },
    sessions::peers::{Lifecycle, Slot},
};
use dope::{
    core::{
        driver::{self, route::KeyTag},
        executor::task::{context::Context, wait},
    },
    manifold::client::conn,
};
use o3::{alloc, base::cell::region};
use sealed::signals::Signals;
use std::{cell, pin, task::Poll};

pub struct Shared<'d, const ID: u8, P: ready::Policy> {
    pub(crate) database: crate::Config,
    pub(crate) index: ready::raw::Index<'d, ID, P>,
    pub(super) next: cell::Cell<Step>,
    pub(crate) notifications: notify::Queue<'d>,
    pub(crate) signals: Signals<'d, ID>,
    pub(crate) scram: crate::port::raw::Scram<'d, ID>,
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn try_new<M>(
        db: crate::Config,
        config: &config::Config<P, M>,
        driver: driver::Reference<'d>,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        let layouts = &config.layouts;
        let cap = layouts.ready.capacity;
        let wait = wait::Capacity::new(config.admission_waiters);
        Ok(Self {
            database: db,
            index: ready::raw::Index::try_new(layouts.ready, driver)?,
            next: cell::Cell::new(Step::Retire),
            notifications: notify::Queue::try_new(
                driver,
                layouts.notifications,
                config.memory_bound().notification_bytes,
                wait,
                proof,
            )?,
            signals: Signals::new(driver, wait),
            scram: crate::port::raw::Scram::try_new(cap, proof)?,
        })
    }

    /// Operations can use prepared peers while another connection is opening.
    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        match self.signals.failure() {
            Some(crate::reply::Error::Open(_)) if self.index.count() != 0 => None,
            failure => failure,
        }
    }

    pub(crate) fn fail(&self, error: crate::Error) {
        self.signals.record_fatal(error);
        self.wake_all();
    }

    pub(crate) fn wake_ready(&self) {
        self.signals.ready.notify();
        self.signals.egress.notify();
    }

    pub(crate) fn reconnect<const WAKE: bool>(
        &self,
        conn: conn::Id<'d, KeyTag<ID>>,
        mut cause: crate::Error,
    ) {
        ready::raw::Entry::close::<WAKE, false>(self, conn, &mut cause, Disposition::Reconnect);
    }

    pub(in crate::port) fn slot(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Option<&Row<'d, ID>> {
        self.index.values().get(lane.slot().index().into_usize())
    }

    pub(crate) fn connection(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(&Slot<'d, ID>, Lifecycle)> {
        let slot = self.slot(token.lane())?;
        let (_, phase) = slot.current(token)?;
        Some((slot, phase))
    }

    pub(crate) fn wake(&self, id: conn::Id<'d, KeyTag<ID>>) {
        if let Some((bound, _)) = self.slot(id.lane()).and_then(|slot| slot.current(id)) {
            bound.ready.wake();
        }
    }

    pub(crate) fn wake_all(&self) {
        self.wake_ready();
        self.notifications.waiters.notify();
        self.signals.frames.notify();
    }

    pub(crate) fn held(&self, id: Transaction<'d, ID>) -> Option<ready::raw::Entry<'_, 'd, ID, P>> {
        let entry = ready::raw::Entry::lookup(self, id.conn.index().into())?;
        entry.slot().held(id)?;
        Some(entry)
    }

    pub(crate) fn poll_settled<'target>(
        &'target self,
        Finalizing(target): Finalizing<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &Context<'_, 'd>,
    ) -> Poll<Result<(), wait::Error<'d>>> {
        if let Some(entry) = ready::raw::Entry::lookup(self, target.conn.index().into())
            && entry.slot().owner::<true>(&target).is_some()
        {
            entry.try_register(waiter, ctx)?;
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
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
    pub(super) fn next(self) -> Self {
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
