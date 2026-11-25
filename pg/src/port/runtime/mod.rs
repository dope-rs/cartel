use crate::port::{Disposition, config};
use crate::protocol::scram;
use dope::core::driver::{self, route};
use dope::manifold::client::{close, conn};
use dope_fiber::wait;
use o3::alloc;
use o3::base::cell::region;
use std::cell;

pub(crate) mod notify;
pub(crate) mod ready;
mod states;
pub(crate) mod tx;
mod waiters;

pub(crate) struct Shared<'d, const ID: u8, P: ready::Policy> {
    pub(crate) database: crate::Config,
    index: ready::Index<'d, ID, P>,
    next: cell::Cell<waiters::Step>,
    ready_waiters: wait::Notifier<'d>,
    pub(crate) frame_waiters: wait::Notifier<'d>,
    transactions: waiters::Table<'d, ID>,
    pub(crate) notifications: notify::Queue<'d>,
    pub(crate) signals: states::Signals<'d, ID>,
    pub(crate) scram: scram::Runtime<'d, ID>,
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn try_new(
        db: crate::Config,
        config: &config::Configuration<P>,
        driver: driver::Reference<'d>,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        let caps = config.capacities();
        let cap = config.side().primary();
        let wait = wait::Capacity::new(caps.admission_waiters);
        let layouts = config.layouts();
        Ok(Self {
            database: db,
            index: ready::Index::try_new(layouts.ready)?,
            next: cell::Cell::new(waiters::Step::Retire),
            ready_waiters: wait::Notifier::new(driver, wait),
            frame_waiters: wait::Notifier::new(driver, wait),
            transactions: waiters::Table::try_new(driver, cap)?,
            notifications: notify::Queue::try_new(
                driver,
                layouts.notifications,
                caps.notifications.bytes,
                wait,
                proof,
            )?,
            signals: states::Signals {
                cause: cell::Cell::new(None),
                // Each admission waiter retains one distinct request-pool frame.
                egress: wait::Notifier::new(driver, wait::Capacity::new(caps.requests.frames)),
            },
            scram: scram::Runtime::try_new(cap, proof)?,
        })
    }

    /// Operations can use prepared peers while another connection is opening.
    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        match self.signals.failure() {
            Some(crate::reply::Error::Open(_)) if self.count() != 0 => None,
            failure => failure,
        }
    }

    pub(crate) fn reject(&self, reason: close::Reason) {
        self.fail(crate::Error::Connection(reason));
    }

    pub(crate) fn fail(&self, error: crate::Error) {
        self.signals.record_fatal(error);
        self.wake_all();
    }

    pub(crate) fn wake_ready(&self) {
        self.ready_waiters.notify();
        self.signals.egress.notify();
    }

    pub(crate) fn try_close(
        &self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        cause: &mut crate::Error,
        mode: Disposition,
    ) -> Option<driver::schedule::ready::Target<'d>> {
        self.entry(conn.index().into_usize())?
            .close(conn, cause, mode)
    }

    pub(crate) fn reconnect(&self, conn: conn::Id<'d, route::KeyTag<ID>>, mut cause: crate::Error) {
        if let Some(wake) = self.try_close(conn, &mut cause, Disposition::Reconnect) {
            wake.wake();
        }
    }
}
