pub mod peers;
use crate::{
    port::{
        Disposition, config, notify,
        ready::{
            self, Policy,
            targets::{Generation, Table, Transaction},
        },
        sessions::peers::{Lifecycle, Settlement, Slot, State},
    },
    reply::server,
};
use dope::{
    core::{
        driver::{
            self,
            route::{self, KeyTag},
            schedule::ready::Target,
        },
        executor::task::{context::Context, wait},
    },
    manifold::client::{
        attempt,
        conn::{self, open},
    },
};
use o3::{alloc, base::cell::region, depot};
use std::{cell, mem::forget, pin, task::Poll};

pub struct Shared<'d, const ID: u8, P: ready::Policy> {
    pub(crate) database: crate::Config,
    pub(crate) index: ready::raw::Index<'d, ID, P>,
    pub(super) next: cell::Cell<Step>,
    pub(super) transactions: Table<'d, ID>,
    pub(crate) notifications: notify::Queue<'d>,
    pub(crate) signals: Signals<'d, ID>,
    pub(crate) scram: crate::port::raw::Scram<'d, ID>,
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn try_new(
        db: crate::Config,
        config: &config::Config<P>,
        driver: driver::Reference<'d>,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        let caps = config.capacities();
        let cap = config.side().primary();
        let wait = wait::Capacity::new(caps.admission_waiters);
        let layouts = config.layouts();
        Ok(Self {
            database: db,
            index: ready::raw::Index::try_new(layouts.ready)?,
            next: cell::Cell::new(Step::Retire),
            transactions: Table::try_new(driver, cap)?,
            notifications: notify::Queue::try_new(
                driver,
                layouts.notifications,
                caps.notifications.bytes,
                wait,
                proof,
            )?,
            signals: Signals {
                cause: cell::Cell::new(None),
                egress: wait::Notifier::new(driver, wait),
                ready: wait::Notifier::new(driver, wait),
                frames: wait::Notifier::new(driver, wait),
            },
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

    pub(crate) fn try_close(
        &self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        cause: &mut crate::Error,
        mode: Disposition,
    ) -> Option<Target<'d>> {
        ready::raw::Entry::lookup(self, conn.index().into())?.close(conn, cause, mode)
    }

    pub(crate) fn reconnect(&self, conn: conn::Id<'d, route::KeyTag<ID>>, mut cause: crate::Error) {
        if let Some(wake) = self.try_close(conn, &mut cause, Disposition::Reconnect) {
            wake.wake();
        }
    }
}
impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(in crate::port) fn slot(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.index.values().get(lane.slot().index().into_usize())
    }

    pub(crate) fn connection(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.slot(token.lane())
            .filter(|slot| slot.current(token).is_some())
    }

    pub(crate) fn abort<const FINAL: bool>(
        &self,
        conn: conn::Id<'d, KeyTag<ID>>,
        epoch: Generation,
        cause: &crate::Error,
    ) {
        if let Some(entry) = ready::raw::Entry::lookup(self, conn.index().into()) {
            entry.abort::<FINAL>(conn, epoch, cause);
        }
    }

    pub(crate) fn wake(&self, id: conn::Id<'d, KeyTag<ID>>) {
        if let Some((bound, _)) = self.slot(id.lane()).and_then(|slot| slot.current(id)) {
            bound.ready.wake();
        }
    }

    pub(in crate::port) fn close_error(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<crate::Error> {
        let slot = self.slot(id.lane())?;
        let (_, Lifecycle::Closing { .. }) = slot.current(id)? else {
            return None;
        };
        // SAFETY: the same live slot is Closing for this exact connection.
        Some(Slot::failure(unsafe { depot::raw::Proof::new(slot) }))
    }
}

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(crate) fn wake_all(&self) {
        self.signals.ready.notify();
        self.transactions.wake_all();
        self.notifications.waiters.notify();
        self.signals.egress.notify();
        self.signals.frames.notify();
    }
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn held(&self, id: Transaction<'d, ID>) -> Option<ready::raw::Entry<'_, 'd, ID, P>> {
        let entry = ready::raw::Entry::lookup(self, id.conn.index().into())?;
        entry.slot().held(id)?;
        Some(entry)
    }

    pub(crate) fn poll_settled<'target>(
        &'target self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &Context<'_, 'd>,
    ) -> Poll<Result<Settlement, wait::Error<'d>>> {
        if let Some(entry) = ready::raw::Entry::lookup(self, target.conn.index().into()) {
            let slot = entry.slot();
            if let Some((kind, _)) = slot.access(target.conn) {
                if matches!(slot.access_value(kind),
                    State::Reserved(current) | State::Held(current) | State::Finalizing(current)
                        if current == target.generation)
                {
                    entry.try_register(target, waiter, ctx)?;
                    return Poll::Pending;
                }
                return Poll::Ready(Ok(Settlement::Reusable));
            }
        }
        Poll::Ready(Ok(Settlement::Lost))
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
enum Failure<'d, const ID: u8> {
    Driver(crate::Error),
    Open(crate::reply::Open<'d, ID>),
    Server(server::Diagnostic<'d>),
}

pub(crate) struct Signals<'d, const ID: u8> {
    cause: cell::Cell<Option<Failure<'d, ID>>>,
    pub(crate) egress: wait::Notifier<'d>,
    pub(crate) ready: wait::Notifier<'d>,
    pub(crate) frames: wait::Notifier<'d>,
}

impl<'d, const ID: u8> Signals<'d, ID> {
    pub(crate) fn is_failed(&self) -> bool {
        // SAFETY: this observation neither mutates the cell nor calls user code.
        unsafe { &*self.cause.as_ptr() }.is_some()
    }

    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        // SAFETY: copying errors and retaining the local diagnostic neither mutate
        // this cell nor call user code. No borrowed cause escapes this match.
        match unsafe { &*self.cause.as_ptr() } {
            Some(Failure::Driver(error)) => Some(crate::reply::Error::Driver(*error)),
            Some(Failure::Open(cause)) => Some(crate::reply::Error::Open(*cause)),
            Some(Failure::Server(error)) => Some(match error.try_clone() {
                Ok(error) => crate::reply::Error::Server(error),
                Err(error) => crate::reply::Error::Driver(crate::Error::ResponseRetain(error)),
            }),
            None => None,
        }
    }

    pub(crate) fn clear_open(&self) {
        // SAFETY: this observation ends before replacement and calls no user code.
        let clear = matches!(unsafe { &*self.cause.as_ptr() }, Some(Failure::Open(_)));
        if clear {
            forget(self.cause.replace(None));
        }
    }

    pub(crate) fn record_fatal(&self, error: crate::Error) {
        self.record_cause(Failure::Driver(error));
    }

    pub(crate) fn record_reply(&self, error: server::Diagnostic<'d>) {
        self.record_cause(Failure::Server(error));
    }

    fn record_cause(&self, failure: Failure<'d, ID>) {
        // SAFETY: this observation ends before replacement or diagnostic destruction.
        let replace = matches!(
            unsafe { &*self.cause.as_ptr() },
            None | Some(Failure::Open(_))
        );
        if replace {
            forget(self.cause.replace(Some(failure)));
        }
    }

    pub(crate) fn exhaust(&self, key: attempt::Id<'d, route::KeyTag<ID>>, cause: open::Exhaustion) {
        self.record_cause(Failure::Open(crate::reply::Open::Exhaustion { key, cause }));
    }

    pub(crate) fn failed(
        &self,
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: attempt::ConnectFault,
    ) {
        self.record_cause(Failure::Open(crate::reply::Open::Transport { key, cause }));
    }
}
