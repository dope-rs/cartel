use crate::{
    Error, api,
    client::{self, conn},
};
use cartel_core::deadline::{self, Start as _};
use dope::core::driver::schedule::clock::timer;
use dope::core::executor::task::{self, context::PollCall, wait};
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::mem::replace;
use std::task::{Poll, ready};

#[pin_project::pin_project]
pub(in crate::client) struct Acquire<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    clock: Result<timer::Alarm<'d>, timer::Exhausted>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> Acquire<'app, 's, 'd, B, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>) -> Self {
        Self {
            redis,
            clock: redis.port.deadline.reserve(),
            waiter: wait::Waiter::new(),
        }
    }
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> task::Fiber<'d> for Acquire<'app, 's, 'd, B, ID> {
    type Output = Result<conn::Connection<'app, 's, 'd, B, ID>, crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let redis = *this.redis;
        let port = redis.port;
        let alarm = match this.clock {
            Ok(alarm) => alarm,
            Err(cause) => return Poll::Ready(Err(crate::Error::Deadline(*cause))),
        };
        if port.deadline.poll(alarm, cx).is_ready() {
            return Poll::Ready(Err(
                deadline::Elapsed::new(deadline::RequestPhase::Lease).into()
            ));
        }
        if let Some((slot, _)) = port.try_lease(cx.region_token()) {
            return Poll::Ready(Ok(conn::Connection { redis, slot }));
        }
        if !port.routes.is_active()
            && let Some(cause) = port.activity.fatal_cause(cx.region_token())
        {
            return Poll::Ready(Err(cause));
        }
        port.activity
            .leases
            .try_register(this.waiter.as_ref(), cx)
            .map_err(Error::Wait)?;
        Poll::Pending
    }
}

pub(in crate::client) trait Source<C> {
    type Frame;

    fn acquire(&self, client: C) -> Option<Self::Frame>;
}

impl<C: Return<Item = pool::Span>> Source<C> for &pool::Pool {
    type Frame = Lease<C, lease::Open>;

    fn acquire(&self, client: C) -> Option<Self::Frame> {
        Some(Lease::open(client, pool::Pool::acquire(self)?))
    }
}

impl<C> Source<C> for pool::Limit<&pool::Pool, ()> {
    type Frame = pool::Limit<pool::Span, ()>;

    fn acquire(&self, _client: C) -> Option<Self::Frame> {
        pool::Limit::acquire(self)
    }
}

#[pin_project::pin_project]
pub(in crate::client) struct Frame<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    pool: P,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
    clock: Poll<Result<timer::Alarm<'d>, timer::Exhausted>>,
}

impl<'app, 's, 'd, B: ?Sized, P, const ID: u8> Frame<'app, 's, 'd, B, P, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>, pool: P) -> Self {
        Self {
            redis,
            pool,
            waiter: wait::Waiter::new(),
            clock: Poll::Ready(redis.port.deadline.reserve()),
        }
    }
}

impl<'app, 's, 'd, B: ?Sized, P, const ID: u8> task::Fiber<'d> for Frame<'app, 's, 'd, B, P, ID>
where
    P: Source<client::Redis<'app, 's, 'd, B, ID>>,
{
    type Output = Result<api::Acquired<'d, P::Frame>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let redis = *this.redis;
        let port = redis.port;
        let reserved = replace(this.clock, Poll::Pending).map_err(Error::Deadline)?;
        let alarm = ready!(port.deadline.poll_admit::<Error<ID>>(reserved, cx))?;
        if let Some(frame) = this.pool.acquire(redis) {
            return Poll::Ready(Ok(api::Acquired {
                frame,
                deadline: alarm,
            }));
        }
        if !port.routes.is_active()
            && let Some(cause) = port.activity.fatal_cause(cx.region_token())
        {
            return Poll::Ready(Err(cause));
        }
        port.activity
            .dispatch
            .try_register(this.waiter.as_ref(), cx)
            .map_err(Error::Wait)?;
        *this.clock = Poll::Ready(Ok(alarm.into()));
        Poll::Pending
    }
}

#[pin_project::pin_project]
pub(in crate::client) struct Ready<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> Ready<'app, 's, 'd, B, ID> {
    pub(in crate::client) const fn new(redis: client::Redis<'app, 's, 'd, B, ID>) -> Self {
        Self {
            redis,
            waiter: wait::Waiter::new(),
        }
    }
}

impl<'d, B: ?Sized, const ID: u8> task::Fiber<'d> for Ready<'_, '_, 'd, B, ID> {
    type Output = Result<(), crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = this.redis.port;
        if port.routes.is_active() {
            return Poll::Ready(Ok(()));
        }
        if let Some(cause) = port.activity.fatal_cause(cx.region_token()) {
            return Poll::Ready(Err(cause));
        }
        port.activity
            .dispatch
            .try_register(this.waiter.as_ref(), cx)
            .map_err(Error::Wait)?;
        Poll::Pending
    }
}
