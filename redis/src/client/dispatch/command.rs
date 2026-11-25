use std::{marker, mem::{ManuallyDrop, MaybeUninit}, pin, ptr, task::Poll};

use cartel_core::{deadline, reply::{order, recv}};
use dope::{core::driver::{route, schedule::clock::timer}, manifold::client::conn};
use dope_fiber::{abi, context, wait};
use o3::base::cell::region;

use crate::{client::{self, ReplyError}, port::schedule, protocol::parser::frame, request, request::encode, value};

type Admitted<'app, 's, 'd> =
    recv::Registration<'app, 'd, frame::Stored<'s, 'd>, client::Failure<'d>>;

pub(in crate::client) trait Target<'app, 's: 'app, 'd: 's, const ID: u8>:
    Sized + AsRef<crate::Port<'s, 'd, ID>>
{
    type Provider: ?Sized;

    fn redis(&self) -> client::Redis<'app, 's, 'd, Self::Provider, ID>;

    fn try_admit(
        &self,
        frame: encode::Complete,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<
        (conn::Id<'d, route::KeyTag<ID>>, Admitted<'app, 's, 'd>),
        schedule::Reject<'d, ID>,
    >;
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for client::Redis<'app, 's, 'd, B, ID>
{
    type Provider = B;

    fn redis(&self) -> client::Redis<'app, 's, 'd, B, ID> {
        *self
    }

    fn try_admit(
        &self,
        frame: encode::Complete,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<
        (conn::Id<'d, route::KeyTag<ID>>, Admitted<'app, 's, 'd>),
        schedule::Reject<'d, ID>,
    > {
        let redis = *self;
        match redis.port.try_pool(region, frame) {
            Err(schedule::Reject::Blocked {
                cause: crate::Block::Inactive,
                frame,
            }) => match redis.port.activity.fatal_cause(region) {
                Some(cause) => Err(schedule::Reject::Failed(cause)),
                None => Err(schedule::Reject::Blocked {
                    cause: crate::Block::Inactive,
                    frame,
                }),
            },
            result => result,
        }
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for &mut schedule::Lease<'app, 's, 'd, B, ID>
{
    type Provider = B;

    fn redis(&self) -> client::Redis<'app, 's, 'd, B, ID> {
        schedule::Lease::redis(self)
    }

    fn try_admit(
        &self,
        frame: encode::Complete,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<
        (conn::Id<'d, route::KeyTag<ID>>, Admitted<'app, 's, 'd>),
        schedule::Reject<'d, ID>,
    > {
        let redis = schedule::Lease::redis(self);
        let token = self.target();
        redis.port.try_dispatch_lease(region, frame, token)
    }
}

#[repr(u8)]
enum Phase {
    Empty = 0,
    Admission = Active::Admission as u8,
    Response = Active::Response as u8,
    Request = Active::Request as u8,
    Deadline = Active::Deadline as u8,
}

#[repr(u8)]
enum Active {
    Admission = 1,
    Response = 2,
    Request = 3,
    Deadline = 4,
}

union Values<'app, 's, 'd, const ID: u8> {
    admission: ManuallyDrop<encode::Complete>,
    response: ManuallyDrop<(conn::Id<'d, route::KeyTag<ID>>, Admitted<'app, 's, 'd>)>,
    request: request::Error,
    deadline: timer::Exhausted,
}

#[pin_project::pin_project(PinnedDrop)]
#[doc(hidden)]
pub struct Command<'app, 's: 'app, 'd: 's, T, D, const ID: u8>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    target: T,
    phase: Phase,
    values: Values<'app, 's, 'd, ID>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    decoder: marker::PhantomData<fn(D) -> D>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's: 'app, 'd: 's, T, D, const ID: u8> Command<'app, 's, 'd, T, D, ID>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    pub(in crate::client) fn rejected(target: T, error: request::Error) -> Self {
        Self {
            target,
            phase: Phase::Request,
            values: Values { request: error },
            alarm: MaybeUninit::uninit(),
            decoder: marker::PhantomData,
            waiter: wait::Waiter::new(),
        }
    }

    pub(in crate::client) fn new(
        target: T,
        frame: Result<encode::Complete, request::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Self {
        match frame {
            Err(error) => {
                target.as_ref().activity.wake_send();
                Self::rejected(target, error)
            },
            Ok(frame) => match clock.reserve() {
                Ok(alarm) => Self {
                    target,
                    phase: Phase::Admission,
                    values: Values { admission: ManuallyDrop::new(frame) },
                    alarm: MaybeUninit::new(alarm),
                    decoder: marker::PhantomData,
                    waiter: wait::Waiter::new(),
                },
                Err(error) => {
                    target.as_ref().discard(frame);
                    Self {
                        target,
                        phase: Phase::Deadline,
                        values: Values { deadline: error },
                        alarm: MaybeUninit::uninit(),
                        decoder: marker::PhantomData,
                        waiter: wait::Waiter::new(),
                    }
                }
            },
        }
    }
}

#[pin_project::pinned_drop]
impl<'app, 's: 'app, 'd: 's, T, D, const ID: u8> PinnedDrop
    for Command<'app, 's, 'd, T, D, ID>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.project();
        match this.phase {
            Phase::Admission => {
                // SAFETY: this phase owns the frame and initialized Alarm exactly once.
                let frame = unsafe { ManuallyDrop::take(&mut this.values.admission) };
                this.target.as_ref().discard(frame);
                unsafe { this.alarm.assume_init_drop() };
            }
            Phase::Response => {
                // SAFETY: this phase owns the registration and initialized Alarm.
                let (_, reply) = unsafe { ManuallyDrop::take(&mut this.values.response) };
                reply.retire();
                unsafe { this.alarm.assume_init_drop() };
            }
            Phase::Empty | Phase::Request | Phase::Deadline => {}
        }
    }
}

impl<'app, 's: 'app, 'd: 's, T, D, O, const ID: u8> abi::Fiber<'d>
    for Command<'app, 's, 'd, T, D, ID>
where
    T: Target<'app, 's, 'd, ID>,
    D: crate::api::decode::Decode<client::Redis<'app, 's, 'd, T::Provider, ID>, Output = O>,
{
    type Output = Result<O, ReplyError<'app, 'd, ID>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, mut cx) = call.into_parts();
        let this = this.project();
        let redis = this.target.redis();
        let waiter = this.waiter.as_ref();
        // SAFETY: PollCall belongs to the unfinished Task; Ready ends polling authority.
        let active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
        match active {
            Active::Request => {
                let error = unsafe { this.values.request };
                *this.phase = Phase::Empty;
                return Poll::Ready(Err(crate::Error::Request(error).into()));
            }
            Active::Deadline => {
                let error = unsafe { this.values.deadline };
                *this.phase = Phase::Empty;
                return Poll::Ready(Err(crate::Error::Deadline(error).into()));
            }
            Active::Admission => {
                let expired = deadline::poll(
                    unsafe { this.alarm.assume_init_ref() },
                    Some(&redis.port.deadline.window),
                    cx.as_mut(),
                ).is_ready();
                if expired {
                    unsafe { this.alarm.assume_init_drop() };
                    let frame = unsafe { ManuallyDrop::take(&mut this.values.admission) };
                    *this.phase = Phase::Empty;
                    waiter.unregister();
                    this.target.as_ref().discard(frame);
                    let due = deadline::Elapsed::new(deadline::RequestPhase::Admission);
                    return Poll::Ready(Err(crate::Error::from(due).into()));
                }
                let frame = unsafe { ManuallyDrop::take(&mut this.values.admission) };
                *this.phase = Phase::Empty;
                let (token, reply) = match this.target.try_admit(frame, cx.as_mut().region_token()) {
                    Ok(admitted) => admitted,
                    Err(schedule::Reject::Blocked { cause, frame }) => {
                        if let Err(error) = redis.port.activity.try_dispatch(waiter, cx.as_ref()) {
                            waiter.unregister();
                            this.target.as_ref().discard(frame);
                            unsafe { this.alarm.assume_init_drop() };
                            return Poll::Ready(Err(crate::Error::Dispatch {
                                blocked: cause, wait: error,
                            }.into()));
                        }
                        this.values.admission = ManuallyDrop::new(frame);
                        *this.phase = Phase::Admission;
                        return Poll::Pending;
                    }
                    Err(schedule::Reject::Failed(error)) => {
                        waiter.unregister();
                        this.target.as_ref().activity.wake_send();
                        unsafe { this.alarm.assume_init_drop() };
                        return Poll::Ready(Err(error.into()));
                    }
                };
                waiter.unregister();
                this.values.response = ManuallyDrop::new((token, reply));
                *this.phase = Phase::Response;
            }
            Active::Response => {
                if deadline::poll(
                    unsafe { this.alarm.assume_init_ref() },
                    Some(&redis.port.deadline.window),
                    cx.as_mut(),
                ).is_ready() {
                    unsafe { this.alarm.assume_init_drop() };
                    let (token, reply) = unsafe { ManuallyDrop::take(&mut this.values.response) };
                    *this.phase = Phase::Empty;
                    if matches!(
                        reply.retire_order(cx.as_mut().region_token()),
                        order::State::Linked,
                    ) {
                        redis.port.reconnect(token, cx.as_mut().region_token());
                    }
                    return Poll::Ready(Err(crate::Error::from(schedule::RESPONSE_TIMEOUT).into()));
                }
            }
        }
        // Both live arms establish this same response; admission used this poll's clock sample.
        let reply = unsafe { &mut this.values.response.1 };
        let wake = cx.as_ref().completion();
        let Poll::Ready(result) = reply.poll_retained::<crate::Error<'d, ID>>(
            cx.as_mut().region_token(), Some(wake),
        ) else {
            return Poll::Pending;
        };
        let (_, reply) = unsafe { ManuallyDrop::take(&mut this.values.response) };
        *this.phase = Phase::Empty;
        reply.retire();
        let reply: Result<_, ReplyError<'app, 'd, ID>> = match result {
            Ok(Some(retained)) => {
                let (frame, keep) = retained.into_parts();
                Ok(value::Reply::new(frame, keep))
            }
            Ok(None) => Err(crate::Error::<'d, ID>::ReplySlotEmpty.into()),
            Err(cause) => Err(cause.into()),
        };
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(D::decode(reply?))
    }
}
