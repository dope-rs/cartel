use crate::reply::server;
use dope::{
    core::driver::{self, route},
    manifold::client::{attempt, conn::open},
};
use dope_fiber::task::wait;
use o3::buffer::resident;
use std::cell::Cell;

enum Failure<'d, const ID: u8> {
    Driver(crate::Error),
    Open(crate::reply::Open<'d, ID>),
    Server(server::Diagnostic<resident::State<'d>>),
}

pub(crate) struct Signals<'d, const ID: u8> {
    cause: Cell<Option<Failure<'d, ID>>>,
    pub(crate) egress: wait::Notifier<'d>,
    pub(crate) ready: wait::Notifier<'d>,
    pub(crate) frames: wait::Notifier<'d>,
}

impl<'d, const ID: u8> Signals<'d, ID> {
    pub(in crate::port::sessions) fn new(
        driver: driver::Reference<'d>,
        wait: wait::Capacity,
    ) -> Self {
        Self {
            cause: Cell::new(None),
            egress: wait::Notifier::new(driver, wait),
            ready: wait::Notifier::new(driver, wait),
            frames: wait::Notifier::new(driver, wait),
        }
    }

    pub(crate) fn wake_ready(&self) {
        self.ready.notify();
        self.egress.notify();
    }

    pub(crate) fn record_fatal(&self, error: crate::Error) {
        self.record(Some(Failure::Driver(error)));
    }

    pub(crate) fn record_reply(&self, error: server::Diagnostic<resident::State<'d>>) {
        self.record(Some(Failure::Server(error)));
    }

    pub(crate) fn exhaust(&self, key: attempt::Id<'d, route::KeyTag<ID>>, cause: open::Exhaustion) {
        self.record(Some(Failure::Open(crate::reply::Open::Exhaustion {
            key,
            cause,
        })));
    }

    pub(crate) fn failed(
        &self,
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: attempt::ConnectFault,
    ) {
        self.record(Some(Failure::Open(crate::reply::Open::Transport {
            key,
            cause,
        })));
    }

    pub(crate) fn is_failed(&self) -> bool {
        let cause = self.cause.take();
        let failed = cause.is_some();
        self.cause.set(cause);
        failed
    }

    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        let cause = self.cause.take()?;
        let observed = match &cause {
            Failure::Driver(error) => crate::reply::Error::Driver(*error),
            Failure::Open(error) => crate::reply::Error::Open(*error),
            Failure::Server(error) => match error.try_clone() {
                Ok(error) => crate::reply::Error::Server(error),
                Err(error) => error.into(),
            },
        };
        self.cause.set(Some(cause));
        Some(observed)
    }

    pub(crate) fn clear_open(&self) {
        self.record(None);
    }

    fn record(&self, next: Option<Failure<'d, ID>>) {
        let cause = match self.cause.take() {
            None | Some(Failure::Open(_)) => next,
            prior => prior,
        };
        self.cause.set(cause);
    }
}
