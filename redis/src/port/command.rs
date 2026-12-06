use std::{marker, pin, task::Poll};

use cartel_core::{
    deadline,
    reply::{self, order, recv::attach, usage::Counted},
};
use dope::core::executor::task::{self, context::PollCall, wait};
use dope::{
    core::driver::{route, schedule::clock::timer},
    manifold::client::conn,
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    depot::arena::slab,
    mem,
};

use crate::{
    client::{self, conn::Connection},
    port,
    protocol::parser::frame,
    request,
    request::encode,
    value,
};

type Admitted<'app, 's, 'd> = reply::raw::Receiver<
    &'app reply::raw::Arena<
        'd,
        value::Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
        Counted,
        client::Failure<'d>,
        (),
        true,
        0,
    >,
>;

struct Response<'app, 's, 'd, const ID: u8> {
    token: conn::Id<'d, route::KeyTag<ID>>,
    reply: Admitted<'app, 's, 'd>,
    alarm: timer::Alarm<'d>,
}

enum Reject<'input, 'd, const ID: u8> {
    Blocked(
        mem::raw::Occupied<'input, (encode::Complete, timer::Alarm<'d>)>,
        crate::Block,
    ),
    Failed(
        mem::raw::Occupied<'input, (encode::Complete, timer::Alarm<'d>)>,
        crate::Error<'d, ID>,
    ),
}

trait Target<'app, 's: 'app, 'd: 's, const ID: u8>: Sized + AsRef<crate::Port<'s, 'd, ID>> {
    fn port(&self) -> &'app crate::Port<'s, 'd, ID>;

    fn try_admit<'input>(
        &self,
        input: mem::raw::Occupied<'input, (encode::Complete, timer::Alarm<'d>)>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, ID>, Reject<'input, 'd, ID>>;
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for client::Redis<'app, 's, 'd, B, ID>
{
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *self.port
    }

    fn try_admit<'input>(
        &self,
        input: mem::raw::Occupied<'input, (encode::Complete, timer::Alarm<'d>)>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, ID>, Reject<'input, 'd, ID>> {
        let port = self.port();
        if port.responses.is_exhausted() {
            return Err(Reject::Failed(
                input,
                crate::Error::Reply(attach::Error::IdentityExhausted),
            ));
        }
        let mut blocked = crate::Block::Pool;
        for _ in 0..port.routes.len() {
            let Some(conn) = port.routes.next() else {
                break;
            };
            let Some((token, ready)) = conn.target::<false>() else {
                continue;
            };
            let reps = port.lane(token);
            let vacant = match reps.admission(region) {
                Ok(vacant) => vacant,
                Err(slab::Vacancy::Full) => continue,
                Err(slab::Vacancy::IdentityExhausted) => {
                    return Err(Reject::Failed(
                        input,
                        crate::Error::Reply(attach::Error::IdentityExhausted),
                    ));
                }
            };
            let slot = match port.request_lane(token).reserve() {
                Ok(slot) => slot,
                Err(cause) => {
                    blocked = crate::Block::Queue(cause);
                    continue;
                }
            };
            let reply = vacant.register([], ());
            let ((frame, alarm), _) = input.take();
            slot.push(region, frame.into());
            conn.unlink::<0>(token);
            ready.wake();
            return Ok(Response {
                token,
                reply,
                alarm,
            });
        }
        Err(if port.routes.is_active() {
            Reject::Blocked(input, blocked)
        } else {
            match port.activity.fatal_cause(region) {
                Some(cause) => Reject::Failed(input, cause),
                None => Reject::Blocked(input, crate::Block::Inactive),
            }
        })
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for &mut Connection<'app, 's, 'd, B, ID>
{
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *Connection::redis(self).port
    }

    fn try_admit<'input>(
        &self,
        input: mem::raw::Occupied<'input, (encode::Complete, timer::Alarm<'d>)>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, ID>, Reject<'input, 'd, ID>> {
        let port = self.port();
        let Some((token, ready)) = self.target() else {
            return Err(Reject::Failed(input, crate::Error::Unavailable));
        };
        let reps = port.lane(token);
        let slot = match port.request_lane(token).reserve() {
            Ok(slot) => slot,
            Err(cause) => return Err(Reject::Blocked(input, crate::Block::Queue(cause))),
        };
        let reply = match reply::raw::Receiver::try_new(reps, region, [], ()) {
            Ok(reply) => reply,
            Err(cause) => return Err(Reject::Failed(input, crate::Error::Reply(cause))),
        };
        let ((frame, alarm), _) = input.take();
        slot.push(region, frame.into());
        ready.wake();
        Ok(Response {
            token,
            reply,
            alarm,
        })
    }
}

enum Phase<'app, 's, 'd, const ID: u8> {
    Admission(mem::raw::Storage<(encode::Complete, timer::Alarm<'d>)>),
    Response(mem::raw::Storage<Response<'app, 's, 'd, ID>>),
    Request(request::Error),
    Deadline(timer::Exhausted),
}

#[pin_project::pin_project(PinnedDrop)]
#[doc(hidden)]
pub struct Command<'app, 's: 'app, 'd: 's, T, R, const ID: u8>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    target: T,
    phase: Phase<'app, 's, 'd, ID>,
    output: marker::PhantomData<fn(R) -> R>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's: 'app, 'd: 's, T, R, const ID: u8> Command<'app, 's, 'd, T, R, ID>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    pub(crate) fn rejected(target: T, error: request::Error) -> Self {
        Self::from_phase(target, Phase::Request(error))
    }

    pub(crate) fn new(
        target: T,
        frame: Result<encode::Complete, request::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Self {
        let phase = match frame {
            Err(error) => {
                target.as_ref().activity.wake_send();
                Phase::Request(error)
            }
            Ok(frame) => match clock.reserve() {
                Ok(alarm) => Phase::Admission(mem::raw::Storage::filled((frame, alarm), ())),
                Err(error) => {
                    target.as_ref().discard(frame);
                    Phase::Deadline(error)
                }
            },
        };
        Self::from_phase(target, phase)
    }

    fn from_phase(target: T, phase: Phase<'app, 's, 'd, ID>) -> Self {
        Self {
            target,
            phase,
            output: marker::PhantomData,
            waiter: wait::Waiter::new(),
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
            Phase::Admission(storage) => {
                if let Some(input) = storage.occupied() {
                    let ((frame, _alarm), _) = input.take();
                    this.target.as_ref().discard(frame);
                }
            }
            Phase::Response(storage) => {
                if let Some(response) = storage.occupied() {
                    let (response, _) = response.take();
                    response.reply.retire();
                }
            }
            Phase::Request(_) | Phase::Deadline(_) => {}
        }
    }
}

impl<'app, 's: 'app, 'd: 's, T, R, E, const ID: u8> task::Fiber<'d>
    for Command<'app, 's, 'd, T, Result<R, E>, ID>
where
    T: Target<'app, 's, 'd, ID>,
    R: TryFrom<frame::Reply<'s, 'app, 'd, ID>>,
    R::Error: Into<E>,
    crate::Error<'d, ID>: Into<E>,
{
    type Output = Result<R, E>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = this.target.port();
        let waiter = this.waiter.as_ref();
        let response = match this.phase {
            Phase::Request(error) => return Poll::Ready(Err(crate::Error::Request(*error).into())),
            Phase::Deadline(error) => {
                return Poll::Ready(Err(crate::Error::Deadline(*error).into()));
            }
            Phase::Admission(storage) => {
                let Some(input) = storage.occupied() else {
                    return Poll::Pending;
                };
                if port.deadline.poll(&input.get().1, cx).is_ready() {
                    let ((frame, alarm), _) = input.take();
                    drop(alarm);
                    waiter.unregister();
                    port.discard(frame);
                    let due = deadline::Elapsed::new(deadline::RequestPhase::Admission);
                    return Poll::Ready(Err(crate::Error::from(due).into()));
                }
                let accepted = match this.target.try_admit(input, cx.region_token()) {
                    Ok(response) => response,
                    Err(Reject::Blocked(input, cause)) => {
                        if let Err(error) = port.activity.try_dispatch(waiter, cx) {
                            let ((frame, alarm), _) = input.take();
                            waiter.unregister();
                            port.discard(frame);
                            drop(alarm);
                            return Poll::Ready(Err(crate::Error::Dispatch {
                                blocked: cause,
                                wait: error,
                            }
                            .into()));
                        }
                        return Poll::Pending;
                    }
                    Err(Reject::Failed(input, error)) => {
                        let ((frame, alarm), _) = input.take();
                        drop(frame);
                        waiter.unregister();
                        port.activity.wake_send();
                        drop(alarm);
                        return Poll::Ready(Err(error.into()));
                    }
                };
                waiter.unregister();
                *this.phase = Phase::Response(mem::raw::Storage::new(()));
                let Phase::Response(storage) = this.phase else {
                    return Poll::Pending;
                };
                storage.insert(accepted)
            }
            Phase::Response(storage) => {
                let Some(response) = storage.occupied() else {
                    return Poll::Pending;
                };
                if port.deadline.poll(&response.get().alarm, cx).is_ready() {
                    let (response, _) = response.take();
                    drop(response.alarm);
                    if matches!(
                        response.reply.retire_order(cx.region_token()),
                        order::State::Linked
                    ) {
                        port.reconnect(response.token, cx.region_token());
                    }
                    return Poll::Ready(Err(crate::Error::from(port::RESPONSE_TIMEOUT).into()));
                }
                response
            }
        };
        let wake = cx.completion();
        let Poll::Ready(result) = response.get().reply.poll_held::<crate::Error<'d, ID>>(
            cx.region_token(),
            Some(wake),
            (),
        ) else {
            return Poll::Pending;
        };
        let (response, _) = response.take();
        response.reply.retire();
        drop(response.alarm);
        Poll::Ready(match result {
            Ok(Some(retained)) => R::try_from(frame::Reply(retained)).map_err(Into::into),
            Ok(None) => Err(crate::Error::ReplySlotEmpty.into()),
            Err(cause) => Err(cause.into()),
        })
    }
}
