use std::{
    marker,
    mem::{ManuallyDrop, MaybeUninit},
    pin, ptr,
    task::Poll,
};

use cartel_core::{
    deadline,
    reply::{
        self, order,
        recv::{self, attach},
    },
};
use dope::{
    core::driver::{route, schedule::clock::timer},
    manifold::client::conn,
};
use dope_fiber::{abi, context, wait};
use o3::{base::cell::region, buffer::bytes::scope, mem::slot};

use crate::{
    client::{self, ReplyError},
    port::schedule::{self, routes::Access},
    protocol::parser::frame,
    request,
    request::encode,
    value,
};

type Admitted<'app, 's, 'd> =
    recv::Registration<'app, 'd, frame::Stored<'s, 'd>, client::Failure<'d>>;

enum Reject<'d, const ID: u8> {
    Blocked(crate::Block),
    Failed(crate::Error<'d, ID>),
}

trait Target<'app, 's: 'app, 'd: 's, const ID: u8>: Sized + AsRef<crate::Port<'s, 'd, ID>> {
    fn port(&self) -> &'app crate::Port<'s, 'd, ID>;

    fn try_admit(
        &self,
        values: &mut Values<'app, 's, 'd, ID>,
        waiter: pin::Pin<&wait::Waiter<'app, 'd>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), Reject<'d, ID>>;
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for client::Redis<'app, 's, 'd, B, ID>
{
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *self.port
    }

    fn try_admit(
        &self,
        values: &mut Values<'app, 's, 'd, ID>,
        waiter: pin::Pin<&wait::Waiter<'app, 'd>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), Reject<'d, ID>> {
        let port = self.port();
        if port.is_exhausted() {
            return Err(Reject::Failed(crate::Error::Reply(
                attach::Error::IdentityExhausted,
            )));
        }
        let mut blocked = crate::Block::Pool;
        for _ in 0..port.routes.len() {
            let Some(conn) = port.routes.next() else {
                break;
            };
            let Some((token, Access::Shared)) = conn.access() else {
                continue;
            };
            let reps = port.lane(token);
            match reps.registration() {
                reply::Registration::Available => {}
                reply::Registration::Full => continue,
                reply::Registration::IdentityExhausted => {
                    return Err(Reject::Failed(crate::Error::Reply(
                        attach::Error::IdentityExhausted,
                    )));
                }
            }
            let slot = match port.request_lane(token).reserve() {
                Ok(slot) => slot,
                Err(cause) => {
                    blocked = crate::Block::Queue(cause);
                    continue;
                }
            };
            let reply = reps
                .register(region, recv::Accepted::Payload, ())
                .map_err(|cause| Reject::Failed(crate::Error::Reply(cause)))?;
            slot.push(region, values.take_admission().into());
            conn.unlink::<0>(token);
            conn.wake();
            waiter.unregister();
            values.response = ManuallyDrop::new((token, reply));
            return Ok(());
        }
        if port.routes.is_active() {
            Err(Reject::Blocked(blocked))
        } else {
            match port.activity.fatal_cause(region) {
                Some(cause) => Err(Reject::Failed(cause)),
                None => Err(Reject::Blocked(crate::Block::Inactive)),
            }
        }
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for &mut schedule::Lease<'app, 's, 'd, B, ID>
{
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *schedule::Lease::redis(self).port
    }

    fn try_admit(
        &self,
        values: &mut Values<'app, 's, 'd, ID>,
        waiter: pin::Pin<&wait::Waiter<'app, 'd>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), Reject<'d, ID>> {
        let token = self.target();
        let port = self.port();
        let Some(conn) = port.routes.exclusive(token) else {
            return Err(Reject::Failed(crate::Error::Unavailable));
        };
        let reps = port.lane(conn.connection());
        let slot = match port.request_lane(conn.connection()).reserve() {
            Ok(slot) => slot,
            Err(cause) => return Err(Reject::Blocked(crate::Block::Queue(cause))),
        };
        let reply = reps
            .register(region, recv::Accepted::Payload, ())
            .map_err(|cause| Reject::Failed(crate::Error::Reply(cause)))?;
        slot.push(region, values.take_admission().into());
        conn.wake();
        waiter.unregister();
        values.response = ManuallyDrop::new((token, reply));
        Ok(())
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

impl<const ID: u8> Values<'_, '_, '_, ID> {
    fn take_admission(&mut self) -> encode::Complete {
        // SAFETY: callers own the live admission; success consumes it once before installing response.
        unsafe { ManuallyDrop::take(&mut self.admission) }
    }
}

#[pin_project::pin_project(PinnedDrop)]
#[doc(hidden)]
pub struct Command<'app, 's: 'app, 'd: 's, T, R, const ID: u8>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    target: T,
    phase: Phase,
    values: Values<'app, 's, 'd, ID>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    output: marker::PhantomData<fn(R) -> R>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's: 'app, 'd: 's, T, R, const ID: u8> Command<'app, 's, 'd, T, R, ID>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    pub(crate) fn rejected(target: T, error: request::Error) -> Self {
        Self {
            target,
            phase: Phase::Request,
            values: Values { request: error },
            alarm: MaybeUninit::uninit(),
            output: marker::PhantomData,
            waiter: wait::Waiter::new(),
        }
    }

    pub(crate) fn new(
        target: T,
        frame: Result<encode::Complete, request::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Self {
        match frame {
            Err(error) => {
                target.as_ref().activity.wake_send();
                Self::rejected(target, error)
            }
            Ok(frame) => match clock.reserve() {
                Ok(alarm) => Self {
                    target,
                    phase: Phase::Admission,
                    values: Values {
                        admission: ManuallyDrop::new(frame),
                    },
                    alarm: MaybeUninit::new(alarm),
                    output: marker::PhantomData,
                    waiter: wait::Waiter::new(),
                },
                Err(error) => {
                    target.as_ref().discard(frame);
                    Self {
                        target,
                        phase: Phase::Deadline,
                        values: Values { deadline: error },
                        alarm: MaybeUninit::uninit(),
                        output: marker::PhantomData,
                        waiter: wait::Waiter::new(),
                    }
                }
            },
        }
    }
}

#[pin_project::pinned_drop]
impl<'app, 's: 'app, 'd: 's, T, R, const ID: u8> PinnedDrop for Command<'app, 's, 'd, T, R, ID>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.project();
        match this.phase {
            Phase::Admission => {
                // SAFETY: this phase owns the frame and initialized Alarm exactly once.
                let frame = this.values.take_admission();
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

impl<'app, 's: 'app, 'd: 's, T, R, const ID: u8> abi::Fiber<'d> for Command<'app, 's, 'd, T, R, ID>
where
    T: Target<'app, 's, 'd, ID>,
    R: for<'id, 'out> TryFrom<value::Input<'id, 'out, 's, 'app, 'd, ID>>,
    for<'id, 'out> <R as TryFrom<value::Input<'id, 'out, 's, 'app, 'd, ID>>>::Error:
        Into<ReplyError<'app, 'd, ID>>,
{
    type Output = Result<R, ReplyError<'app, 'd, ID>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, mut cx) = call.into_parts();
        let this = this.project();
        let port = this.target.port();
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
                    Some(&port.deadline.window),
                    cx.as_mut(),
                )
                .is_ready();
                if expired {
                    unsafe { this.alarm.assume_init_drop() };
                    let frame = this.values.take_admission();
                    *this.phase = Phase::Empty;
                    waiter.unregister();
                    port.discard(frame);
                    let due = deadline::Elapsed::new(deadline::RequestPhase::Admission);
                    return Poll::Ready(Err(crate::Error::from(due).into()));
                }
                match this
                    .target
                    .try_admit(this.values, waiter, cx.as_mut().region_token())
                {
                    Ok(()) => *this.phase = Phase::Response,
                    Err(Reject::Blocked(cause)) => {
                        if let Err(error) = port.activity.try_dispatch(waiter, cx.as_ref()) {
                            waiter.unregister();
                            let frame = this.values.take_admission();
                            *this.phase = Phase::Empty;
                            port.discard(frame);
                            unsafe { this.alarm.assume_init_drop() };
                            return Poll::Ready(Err(crate::Error::Dispatch {
                                blocked: cause,
                                wait: error,
                            }
                            .into()));
                        }
                        return Poll::Pending;
                    }
                    Err(Reject::Failed(error)) => {
                        let frame = this.values.take_admission();
                        *this.phase = Phase::Empty;
                        drop(frame);
                        waiter.unregister();
                        port.activity.wake_send();
                        unsafe { this.alarm.assume_init_drop() };
                        return Poll::Ready(Err(error.into()));
                    }
                }
            }
            Active::Response => {
                if deadline::poll(
                    unsafe { this.alarm.assume_init_ref() },
                    Some(&port.deadline.window),
                    cx.as_mut(),
                )
                .is_ready()
                {
                    unsafe { this.alarm.assume_init_drop() };
                    let (token, reply) = unsafe { ManuallyDrop::take(&mut this.values.response) };
                    *this.phase = Phase::Empty;
                    if matches!(
                        reply.retire_order(cx.as_mut().region_token()),
                        order::State::Linked,
                    ) {
                        port.reconnect(token, cx.as_mut().region_token());
                    }
                    return Poll::Ready(Err(crate::Error::from(schedule::RESPONSE_TIMEOUT).into()));
                }
            }
        }
        // Both live arms establish this same response; admission used this poll's clock sample.
        let reply = unsafe { &mut this.values.response.1 };
        let wake = cx.as_ref().completion();
        let mut place = MaybeUninit::uninit();
        let Poll::Ready(result) = reply.poll_retained::<crate::Error<'d, ID>>(
            cx.as_mut().region_token(),
            Some(wake),
            slot::Vacant::new(&mut place),
        ) else {
            return Poll::Pending;
        };
        let (_, reply) = unsafe { ManuallyDrop::take(&mut this.values.response) };
        *this.phase = Phase::Empty;
        reply.retire();
        let retained: Result<_, ReplyError<'app, 'd, ID>> = match result {
            Ok(Some(retained)) => Ok(retained),
            Ok(None) => Err(crate::Error::ReplySlotEmpty.into()),
            Err(cause) => Err(cause.into()),
        };
        unsafe { this.alarm.assume_init_drop() };
        let retained = retained?;
        Poll::Ready(scope::Owner::with((), |token| {
            R::try_from(frame::Wire::new(retained, token)).map_err(Into::into)
        }))
    }
}
