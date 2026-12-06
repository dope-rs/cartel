use crate::reply::server;
use dope::{
    core::{
        driver::{self, route},
        executor::task::wait,
    },
    manifold::client::{attempt, conn::open},
};
use std::cell;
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
    pub(in crate::port::sessions) fn new(
        driver: driver::Reference<'d>,
        wait: wait::Capacity,
    ) -> Self {
        Self {
            cause: cell::Cell::new(None),
            egress: wait::Notifier::new(driver, wait),
            ready: wait::Notifier::new(driver, wait),
            frames: wait::Notifier::new(driver, wait),
        }
    }

    pub(crate) fn record_fatal(&self, error: crate::Error) {
        self.record_cause(Failure::Driver(error));
    }

    pub(crate) fn record_reply(&self, error: server::Diagnostic<'d>) {
        self.record_cause(Failure::Server(error));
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

    fn cause(&self) -> Option<&Failure<'d, ID>> {
        // SAFETY: this thread-local view is private. Its callers copy or retain
        // the cause synchronously and end the loan before replacing or waking.
        unsafe { &*self.cause.as_ptr() }.as_ref()
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.cause().is_some()
    }

    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        match self.cause() {
            Some(Failure::Driver(error)) => Some(crate::reply::Error::Driver(*error)),
            Some(Failure::Open(cause)) => Some(crate::reply::Error::Open(*cause)),
            Some(Failure::Server(error)) => Some(match error.try_clone() {
                Ok(error) => crate::reply::Error::Server(error),
                Err(error) => error.into(),
            }),
            None => None,
        }
    }

    pub(crate) fn clear_open(&self) {
        if matches!(self.cause(), Some(Failure::Open(_))) {
            // SAFETY: Open is Copy and holds no diagnostic owner to destroy.
            unsafe { self.cause.as_ptr().write(None) };
        }
    }

    fn record_cause(&self, failure: Failure<'d, ID>) {
        if matches!(self.cause(), None | Some(Failure::Open(_))) {
            // SAFETY: the old state is empty or a copy-only open failure.
            unsafe { self.cause.as_ptr().write(Some(failure)) };
        }
    }
}
