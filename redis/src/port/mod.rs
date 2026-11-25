use std::{cell, mem, pin};

use cartel_core::reply::LaneIndex;
use cartel_core::{deadline, reply};
use client::{plan, settings};
use dope::{
    core::driver::{self, route, schedule::app},
    manifold::{
        client::{attempt, close, conn},
        service::bindings::{self, endpoint, failures::External},
    },
    manifold::client::open as opening,
    runtime::client::Bound,
};
use dope_fiber::{context, wait};
use o3::{base::cell::region, depot::{capacity::Physical, raw::Proof, queue::indexed::shared}};
use parser::storage;

use crate::{
    client,
    client::settings::init,
    protocol::{self, parser},
};

mod failures;
mod requests;
pub(crate) mod schedule;

pub(super) struct Activity<'d, const ID: u8> {
    dispatch: wait::Notifier<'d>,
    leases: wait::Notifier<'d>,
    failures: region::Value<region::Identity<'d>, failures::Failures<'d, ID>>,
    terminal: cell::Cell<Option<Stop<'d, ID>>>,
}

#[derive(Clone, Copy)]
pub(super) enum Stop<'d, const ID: u8> {
    Closed(close::Reason),
    ParserWait(shared::Bounds),
    Exhausted {
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: opening::Exhaustion,
    },
}

const _: () = {
    assert!(mem::size_of::<Stop<'static, 17>>() <= mem::size_of::<client::Failure<'static>>());
    assert!(mem::size_of::<Option<Stop<'static, 17>>>() == mem::size_of::<Stop<'static, 17>>());
};

impl<'d, const ID: u8> Activity<'d, ID> {
    pub(super) fn try_dispatch<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: pin::Pin<&context::Context<'poll, 'd>>,
    ) -> Result<(), wait::Error<'d>> {
        self.dispatch.try_register(waiter, ctx)
    }

    pub(super) fn try_lease<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: pin::Pin<&context::Context<'poll, 'd>>,
    ) -> Result<(), wait::Error<'d>> {
        self.leases.try_register(waiter, ctx)
    }

    pub(super) fn fatal_cause(
        &self,
        region: &region::Token<region::Identity<'d>>,
    ) -> Option<crate::Error<'d, ID>> {
        if let Some(cause) = region.borrow(&self.failures).cause() {
            return Some(cause);
        }
        self.terminal.get().map(|cause| match cause {
            Stop::Closed(reason) => client::Failure::from_close(reason).into_error(),
            Stop::ParserWait(cause) => crate::Error::ParserWait(cause),
            Stop::Exhausted { key, cause } => crate::Error::ConnectionExhausted { key, cause },
        })
    }

    pub(super) fn record_stop(&self, err: Stop<'d, ID>) {
        if self.terminal.get().is_none() {
            self.terminal.set(Some(err));
        }
        self.wake_all();
    }

    pub(super) fn wake_send(&self) {
        self.dispatch.notify();
    }

    pub(super) fn wake_lease(&self) {
        self.leases.notify();
    }

    pub(super) fn wake_all(&self) {
        self.wake_send();
        self.wake_lease();
    }

    pub(super) fn flush(&self, work: app::Work<'_, 'd>) {
        self.dispatch.flush(work);
        self.leases.flush(work);
    }

    pub(super) fn is_pending(&self) -> bool {
        self.dispatch.is_pending() || self.leases.is_pending()
    }
}

pub struct Port<'s, 'd, const ID: u8 = 0> {
    pub(super) routes: schedule::Routes<'d, ID>,
    pub(super) queue: cartel_core::queue::Arena<'d, cartel_core::frame::Buffer, ()>,
    pub(super) activity: Activity<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) codec: protocol::Codec<'s, 'd>,
    pub(super) requests: requests::Requests,
    responses: reply::Arena<'d, parser::frame::Stored<'s, 'd>, client::Failure<'d>>,
}

impl<'s, 'd, const ID: u8> Port<'s, 'd, ID> {
    pub(super) fn is_active(&self) -> bool {
        self.routes.is_active()
    }

    pub fn bind<'a, I: Unpin, const EXPECTED: i64, const COUNT: usize>(
        &'a self,
        plan: init::Plan<I, EXPECTED, COUNT>,
    ) -> bindings::Bound<
        'a,
        'd,
        Self,
        init::Plan<I, EXPECTED, COUNT>,
        route::KeyTag<ID>,
        { client::CONNECTOR_CONNECTION_LIMIT },
    > {
        bindings::Bound::bind(self, plan)
    }

    pub fn bind_with<'a, F, I: Unpin, const EXPECTED: i64, const COUNT: usize>(
        &'a self,
        plan: init::Plan<I, EXPECTED, COUNT>,
        failure: F,
    ) -> bindings::Bound<
        'a,
        'd,
        Self,
        init::Plan<I, EXPECTED, COUNT>,
        route::KeyTag<ID>,
        { client::CONNECTOR_CONNECTION_LIMIT },
        External<F>,
    > {
        bindings::Bound::bind_with(self, plan, failure)
    }

    pub fn try_new(
        config: settings::Config,
        parser: &'s storage::Storage<'d>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, plan::Error> {
        let proof = driver.region_token().proof();
        let replies = reply::Storage::try_new(config.arena(), proof)?
            .try_arena::<client::Failure<'d>, ()>()?;
        let capacity = config.waiters();
        let send = wait::Notifier::new(driver.driver_ref(), capacity);
        let lease = wait::Notifier::new(driver.driver_ref(), capacity);
        let requests = requests::Requests::try_new(config)?;
        let failures = failures::Failures::try_new(replies.capacity())?;
        let routes = schedule::Routes::try_new(config.connections())?;
        let queue = cartel_core::queue::Arena::try_new(config.queue(), driver.region_token())?
            .try_bind(replies.capacity())
            .map_err(plan::Error::Queue)?;
        Ok(Self {
            routes,
            queue,
            activity: Activity {
                dispatch: send,
                leases: lease,
                failures: driver.region_token().bind(failures),
                terminal: cell::Cell::new(None),
            },
            deadline: deadline::Source::new(driver.driver_ref().timer(), config.window),
            codec: protocol::Codec::new(config.max_frame(), config.frame_values(), parser),
            requests,
            responses: replies,
        })
    }

    pub(super) fn fail(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        err: client::Failure<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if let Some(connection) = self.withdraw(token, client::Failure::from(&err), region) {
            self.record_fatal(connection, err, region);
            self.activity.wake_all();
        }
    }

    fn clear_fatal(
        &self,
        connection: conn::Id<'d, route::KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let owner = region.borrow_mut(&self.activity.failures);
        // SAFETY: this Port admitted connection against responses; failures has that same extent.
        let physical = unsafe { Proof::<_, Physical>::new((owner, LaneIndex::from_conn(connection.lane()))) };
        drop(failures::Failures::clear(physical));
    }

    fn record_fatal(
        &self,
        connection: conn::Id<'d, route::KeyTag<ID>>,
        failure: client::Failure<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let owner = region.borrow_mut(&self.activity.failures);
        // SAFETY: this Port's routes returned the admitted connection before this projection.
        let physical = unsafe { Proof::<_, Physical>::new((owner, LaneIndex::from_conn(connection.lane()))) };
        drop(failures::Failures::record(physical, failure));
    }

    

    

    pub(super) fn discard<T>(&self, value: T) {
        drop(value);
        self.activity.wake_send();
    }
}

impl<'life, 's, 'd: 'life, const ID: u8>
    endpoint::Provider<'life, 'd, route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>
    for Port<'s, 'd, ID>
where
    Self: 'life,
{
    type Client<'app, B: ?Sized + 'app>
        = client::Redis<'app, 's, 'd, B, ID>
    where
        'life: 'app,
        'd: 'app;

    fn provide<'app, B: ?Sized + 'app>(
        &'life self,
        bound: Bound<'app, 'd, B>,
    ) -> Self::Client<'app, B>
    where
        'life: 'app,
        'd: 'app,
    {
        client::Redis {
            port: bound.bind(self),
        }
    }
}
