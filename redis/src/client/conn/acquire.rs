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
use std::{borrow::Borrow, mem::ManuallyDrop, pin::Pin, ptr, task::Poll};

#[repr(u8)]
enum Phase {
    Empty = 0,
    Waiting = Active::Waiting as u8,
    Failed = Active::Failed as u8,
}

#[repr(u8)]
enum Active {
    Waiting = 1,
    Failed = 2,
}

union Clock<'d> {
    alarm: ManuallyDrop<timer::Alarm<'d>>,
    failed: timer::Exhausted,
}

#[pin_project::pin_project(PinnedDrop)]
pub(in crate::client) struct Acquire<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    phase: Phase,
    clock: Clock<'d>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> Acquire<'app, 's, 'd, B, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>) -> Self {
        match redis.port.deadline.reserve() {
            Ok(alarm) => Self {
                redis,
                phase: Phase::Waiting,
                clock: Clock {
                    alarm: ManuallyDrop::new(alarm),
                },
                waiter: wait::Waiter::new(),
            },
            Err(cause) => Self {
                redis,
                phase: Phase::Failed,
                clock: Clock { failed: cause },
                waiter: wait::Waiter::new(),
            },
        }
    }
}

#[pin_project::pinned_drop]
impl<B: ?Sized, const ID: u8> PinnedDrop for Acquire<'_, '_, '_, B, ID> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let Phase::Waiting = this.phase {
            // SAFETY: this phase owns the initialized Alarm; the waiter drops afterward.
            unsafe { ManuallyDrop::drop(&mut this.clock.alarm) };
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
        // SAFETY: this call belongs to the unfinished task; Ready ends that authority.
        let active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
        match active {
            Active::Failed => {
                let cause = unsafe { this.clock.failed };
                *this.phase = Phase::Empty;
                return Poll::Ready(Err(crate::Error::Deadline(cause)));
            }
            Active::Waiting => {}
        }
        if deadline::poll(
            unsafe { &this.clock.alarm },
            Some(&redis.port.deadline.window),
            cx,
        )
        .is_ready()
        {
            *this.phase = Phase::Empty;
            unsafe { ManuallyDrop::drop(&mut this.clock.alarm) };
            waiter.unregister();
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
        *this.phase = Phase::Empty;
        unsafe { ManuallyDrop::drop(&mut this.clock.alarm) };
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

#[pin_project::pin_project(PinnedDrop)]
pub(in crate::client) struct Frame<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    pool: P,
    phase: Phase,
    clock: Clock<'d>,
    #[pin]
    waiter: ManuallyDrop<wait::Waiter<'app, 'd>>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> Frame<'app, 's, 'd, B, P, ID> {
    pub(in crate::client) fn new(redis: client::Redis<'app, 's, 'd, B, ID>, pool: P) -> Self {
        match redis.port.deadline.reserve() {
            Ok(alarm) => Self {
                redis,
                pool,
                phase: Phase::Waiting,
                clock: Clock {
                    alarm: ManuallyDrop::new(alarm),
                },
                waiter: ManuallyDrop::new(wait::Waiter::new()),
            },
            Err(cause) => Self {
                redis,
                pool,
                phase: Phase::Failed,
                clock: Clock { failed: cause },
                waiter: ManuallyDrop::new(wait::Waiter::new()),
            },
        }
    }
}

#[pin_project::pinned_drop]
impl<B: ?Sized, P, const ID: u8> PinnedDrop for Frame<'_, '_, '_, B, P, ID> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        // SAFETY: this destroys the pinned waiter in place once; its field has no automatic Drop.
        unsafe { ManuallyDrop::drop(this.waiter.get_unchecked_mut()) };
        if let Phase::Waiting = this.phase {
            unsafe { ManuallyDrop::drop(&mut this.clock.alarm) };
        }
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized, P, const ID: u8> task::Fiber<'d>
    for Frame<'app, 's, 'd, B, P, ID>
where
    P: Source<client::Redis<'app, 's, 'd, B, ID>>,
{
    type Output = Result<api::client::Acquired<'d, P::Frame>, crate::Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let redis = *this.redis;
        // SAFETY: the pinned ManuallyDrop field retains its initialized waiter at this address.
        let waiter = unsafe { this.waiter.as_ref().map_unchecked(|waiter| &**waiter) };
        let active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
        match active {
            Active::Failed => {
                let cause = unsafe { this.clock.failed };
                *this.phase = Phase::Empty;
                waiter.unregister();
                return Poll::Ready(Err(crate::Error::Deadline(cause)));
            }
            Active::Waiting => {}
        }
        let alarm = unsafe { ManuallyDrop::take(&mut this.clock.alarm) };
        *this.phase = Phase::Empty;
        let wake = cx.completion();
        let now = cx.driver().driver_ref().clock().now();
        let Some(alarm) = alarm.pending_after(redis.port.deadline.window.borrow(), now, wake)
        else {
            waiter.unregister();
            return Poll::Ready(Err(deadline::Elapsed::new(
                deadline::RequestPhase::Admission,
            )
            .into()));
        };
        if let Some(frame) = this.pool.acquire(redis) {
            let acquired = api::client::Acquired {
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
                    this.clock.alarm = ManuallyDrop::new(alarm.into());
                    *this.phase = Phase::Waiting;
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
