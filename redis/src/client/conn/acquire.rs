use crate::{
    api,
    client::{self, conn},
};
use cartel_core::{
    deadline::{self, Start as _},
    frame::Sensitivity,
};
use dope::core::driver::schedule::clock::timer;
use dope::core::executor::task::{self, context::PollCall, wait};
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::{borrow::Borrow, task::Poll};

#[pin_project::pin_project]
pub(in crate::client) struct Acquire<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    clock: Result<timer::Alarm<'d>, timer::Exhausted>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> Acquire<'app, 's, 'd, B, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>) -> Self {
        Self {
            redis,
            clock: redis.port.deadline.reserve(),
            waiter: wait::Waiter::new(),
        }
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> task::Fiber<'d> for Acquire<'app, 's, 'd, B, ID> {
    type Output = Result<conn::Connection<'app, 's, 'd, B, ID>, crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let redis = *this.redis;
        let waiter = this.waiter.as_ref();
        let alarm = match this.clock {
            Ok(alarm) => alarm,
            Err(cause) => return Poll::Ready(Err(crate::Error::Deadline(*cause))),
        };
        if redis.port.deadline.poll(alarm, cx).is_ready() {
            return Poll::Ready(Err(
                deadline::Elapsed::new(deadline::RequestPhase::Lease).into()
            ));
        }
        let result = if let Some(permit) = redis.port.try_lease(redis, cx.region_token()) {
            Ok(permit)
        } else if !redis.port.is_active()
            && let Some(cause) = redis.port.activity.fatal_cause(cx.region_token())
        {
            Err(cause)
        } else {
            match redis.port.activity.try_lease(waiter, cx) {
                Ok(()) => return Poll::Pending,
                Err(error) => Err(crate::Error::Wait(error)),
            }
        };
        waiter.unregister();
        Poll::Ready(result)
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

impl<C> Source<C> for pool::Limit<&pool::Pool, Sensitivity> {
    type Frame = pool::Limit<pool::Span, Sensitivity>;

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
    clock: Option<Result<timer::Alarm<'d>, timer::Exhausted>>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> Frame<'app, 's, 'd, B, P, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>, pool: P) -> Self {
        Self {
            redis,
            pool,
            waiter: wait::Waiter::new(),
            clock: Some(redis.port.deadline.reserve()),
        }
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> task::Fiber<'d>
    for Frame<'app, 's, 'd, B, P, ID>
where
    P: Source<client::Redis<'app, 's, 'd, B, ID>>,
{
    type Output = Result<api::Acquired<'d, P::Frame>, crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let redis = *this.redis;
        let waiter = this.waiter.as_ref();
        let alarm = match this.clock.take() {
            Some(Ok(alarm)) => alarm,
            Some(Err(cause)) => return Poll::Ready(Err(crate::Error::Deadline(cause))),
            None => return Poll::Pending,
        };
        let wake = cx.completion();
        let now = cx.driver().driver_ref().clock().now();
        let Some(alarm) = alarm.pending_in(redis.port.deadline.window.borrow(), now, wake) else {
            waiter.unregister();
            return Poll::Ready(Err(deadline::Elapsed::new(
                deadline::RequestPhase::Admission,
            )
            .into()));
        };
        if let Some(frame) = this.pool.acquire(redis) {
            let acquired = api::Acquired {
                frame,
                deadline: alarm,
            };
            waiter.unregister();
            return Poll::Ready(Ok(acquired));
        }
        let cause = if !redis.port.is_active()
            && let Some(cause) = redis.port.activity.fatal_cause(cx.region_token())
        {
            cause
        } else {
            match redis.port.activity.try_dispatch(waiter, cx) {
                Ok(()) => {
                    *this.clock = Some(Ok(alarm.into()));
                    return Poll::Pending;
                }
                Err(error) => crate::Error::Wait(error),
            }
        };
        drop(alarm);
        waiter.unregister();
        Poll::Ready(Err(cause))
    }
}

#[pin_project::pin_project]
pub(in crate::client) struct Ready<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> Ready<'app, 's, 'd, B, ID> {
    pub(in crate::client) const fn new(redis: client::Redis<'app, 's, 'd, B, ID>) -> Self {
        Self {
            redis,
            waiter: wait::Waiter::new(),
        }
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> task::Fiber<'d> for Ready<'app, 's, 'd, B, ID> {
    type Output = Result<(), crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let result = if this.redis.port.is_active() {
            Ok(())
        } else if let Some(cause) = this.redis.port.activity.fatal_cause(cx.region_token()) {
            Err(cause)
        } else {
            match this.redis.port.activity.try_dispatch(waiter, cx) {
                Ok(()) => return Poll::Pending,
                Err(error) => Err(crate::Error::Wait(error)),
            }
        };
        waiter.unregister();
        Poll::Ready(result)
    }
}
