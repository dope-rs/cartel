use crate::client;
use crate::port::{Stop, sealed::failures::Failures};
use dope::{
    core::{
        driver::schedule::app::Work,
        executor::task::{context, wait},
    },
    manifold::client::app,
};
use o3::base::cell::region;
use std::{cell, pin};

pub(crate) struct Activity<'d, const ID: u8> {
    pub(crate) dispatch: wait::Notifier<'d>,
    pub(super) leases: wait::Notifier<'d>,
    pub(super) failures: region::Value<region::Identity<'d>, Failures<'d, ID>>,
    pub(super) terminal: cell::Cell<Option<Stop<'d, ID>>>,
}

impl<'d, const ID: u8> Activity<'d, ID> {
    pub(crate) fn try_dispatch<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &context::Context<'poll, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.dispatch.try_register(waiter, ctx)
    }

    pub(crate) fn try_lease<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &context::Context<'poll, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.leases.try_register(waiter, ctx)
    }

    pub(crate) fn fatal_cause(
        &self,
        region: &region::Token<region::Identity<'d>>,
    ) -> Option<crate::Error<'d, ID>> {
        if let Some(cause) = region.borrow(&self.failures).cause() {
            return Some(cause);
        }
        self.terminal.get().map(|cause| match cause {
            Stop::Closed(reason) => client::Failure::from_close(reason).into(),
            Stop::ParserWait(cause) => crate::Error::ParserWait(cause),
            Stop::Exhausted { key, cause } => crate::Error::ConnectionExhausted { key, cause },
        })
    }

    pub(crate) fn record_stop(&self, err: Stop<'d, ID>) {
        if self.terminal.get().is_none() {
            self.terminal.set(Some(err));
        }
        self.wake_all();
    }

    pub(crate) fn wake_send(&self) {
        self.dispatch.notify();
    }

    pub(crate) fn wake_lease(&self) {
        self.leases.notify();
    }

    pub(crate) fn wake_all(&self) {
        self.wake_send();
        self.wake_lease();
    }

    pub(crate) fn flush(&self, work: Work<'_, 'd>) {
        self.dispatch.flush(work);
        self.leases.flush(work);
    }

    pub(crate) fn is_pending(&self) -> bool {
        self.dispatch.is_pending() || self.leases.is_pending()
    }
}

impl<const ID: u8> app::Stop for &Activity<'_, ID> {
    fn stop(self) {
        self.wake_all();
    }
}
