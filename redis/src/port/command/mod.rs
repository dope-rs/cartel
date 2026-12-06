use std::{borrow::Borrow, convert::Infallible, marker, pin, task::Poll};

use cartel_core::{
    deadline,
    reply::{order, recv::attach},
};
use dope::core::executor::task::{self, context::PollCall, wait};
use dope::{
    core::driver::{route, schedule::clock::timer},
    manifold::client::conn,
};
use o3::{base::cell::region, depot::arena::slab, mem};

use crate::{
    client::{self, conn::Connection},
    port::{self, routes::slot, sealed},
    protocol::parser::frame,
    request,
    request::encode,
};

pub(crate) mod sessions;

type Id<'d, const ID: u8> = conn::Id<'d, route::KeyTag<ID>>;
type Input<'i, 'd> = mem::raw::Occupied<'i, (encode::Complete, timer::Alarm<'d>)>;

struct Response<'app, 's, 'd, K> {
    token: K,
    reply: port::Admitted<'app, 's, 'd>,
    alarm: timer::Alarm<'d>,
}

enum Reject<'input, 'd, const ID: u8> {
    Blocked(Input<'input, 'd>, crate::Block),
    Failed(Input<'input, 'd>, crate::Error<'d, ID>),
}

trait Target<'app, 's: 'app, 'd: 's, const ID: u8>: Sized + AsRef<crate::Port<'s, 'd, ID>> {
    type Token: Borrow<Id<'d, ID>>;
    fn port(&self) -> &'app crate::Port<'s, 'd, ID>;

    const MULTI: bool = false;

    fn session(&self) -> Option<&slot::Bound<'app, 'd, ID>> {
        None
    }

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, Self::Token>, Reject<'input, 'd, ID>>;
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for client::Redis<'app, 's, 'd, B, ID>
{
    type Token = Id<'d, ID>;
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *self.port
    }

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, Self::Token>, Reject<'input, 'd, ID>> {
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
            let slot = match sealed::requests(port, reps.index()).reserve() {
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
        Err(blocked_route(port, input, blocked, region))
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for &mut Connection<'app, 's, 'd, B, ID>
{
    type Token = Id<'d, ID>;
    fn port(&self) -> &'app crate::Port<'s, 'd, ID> {
        *Connection::redis(self).port
    }

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Response<'app, 's, 'd, Self::Token>, Reject<'input, 'd, ID>> {
        sessions::pinned(self.port(), self.target(), input, region)
    }
}

fn blocked_route<'input, 'd, const ID: u8>(
    port: &crate::Port<'_, 'd, ID>,
    input: Input<'input, 'd>,
    blocked: crate::Block,
    region: &region::Token<region::Identity<'d>>,
) -> Reject<'input, 'd, ID> {
    if port.routes.is_active() {
        Reject::Blocked(input, blocked)
    } else if let Some(cause) = port.activity.fatal_cause(region) {
        Reject::Failed(input, cause)
    } else {
        Reject::Blocked(input, crate::Block::Inactive)
    }
}

#[pin_project::pin_project(project = Project)]
enum Phase<'app, 's, 'd, L, K> {
    Admission(
        mem::raw::Storage<(encode::Complete, timer::Alarm<'d>)>,
        #[pin] wait::Waiter<'app, 'd>,
    ),
    Response(mem::raw::Storage<Response<'app, 's, 'd, K>>),
    Request(request::Error),
    Deadline(timer::Exhausted),
    Empty(L),
}

trait Empty<R> {
    fn value(&self) -> R;
}

impl<R> Empty<R> for Infallible {
    fn value(&self) -> R {
        match *self {}
    }
}

impl<R: Default> Empty<R> for () {
    fn value(&self) -> R {
        R::default()
    }
}

#[pin_project::pin_project(PinnedDrop)]
#[doc(hidden)]
pub struct Command<'app, 's: 'app, 'd: 's, T, R, const ID: u8, L = Infallible, K = Id<'d, ID>>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    target: T,
    #[pin]
    phase: Phase<'app, 's, 'd, L, K>,
    output: marker::PhantomData<fn(R) -> R>,
}

impl<'s, 'd, T, R, const ID: u8> Command<'_, 's, 'd, T, R, ID, ()>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    pub(crate) fn empty(target: T) -> Self {
        Self::from_phase(target, Phase::Empty(()))
    }
}

impl<'app, 's, 'd, T, R, const ID: u8, L, K> Command<'app, 's, 'd, T, R, ID, L, K>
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
                Ok(alarm) => Phase::Admission(
                    mem::raw::Storage::filled((frame, alarm), ()),
                    wait::Waiter::new(),
                ),
                Err(error) => {
                    target.as_ref().discard(frame);
                    Phase::Deadline(error)
                }
            },
        };
        Self::from_phase(target, phase)
    }

    fn from_phase(target: T, phase: Phase<'app, 's, 'd, L, K>) -> Self {
        Self {
            target,
            phase,
            output: marker::PhantomData,
        }
    }
}

#[pin_project::pinned_drop]
impl<'s, 'd, T, R, const ID: u8, L, K> PinnedDrop for Command<'_, 's, 'd, T, R, ID, L, K>
where
    T: AsRef<crate::Port<'s, 'd, ID>>,
{
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.project();
        match this.phase.project() {
            Project::Admission(storage, _) => {
                if let Some(input) = storage.occupied() {
                    let ((frame, _alarm), _) = input.take();
                    this.target.as_ref().discard(frame);
                }
            }
            Project::Response(storage) => {
                if let Some(response) = storage.occupied() {
                    let (response, _) = response.take();
                    response.reply.retire();
                }
            }
            Project::Request(_) | Project::Deadline(_) | Project::Empty(_) => {}
        }
    }
}

impl<'app, 's, 'd, T, R, E, const ID: u8, L: Empty<R>, K: Borrow<Id<'d, ID>>> task::Fiber<'d>
    for Command<'app, 's, 'd, T, Result<R, E>, ID, L, K>
where
    T: Target<'app, 's, 'd, ID, Token = K>,
    R: TryFrom<frame::Reply<'s, 'app, 'd, ID>>,
    R::Error: Into<E>,
    crate::Error<'d, ID>: Into<E>,
{
    type Output = Result<R, E>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let mut phase = this.phase;
        let response = match phase.as_mut().project() {
            Project::Empty(empty) => return Poll::Ready(Ok(empty.value())),
            Project::Request(error) => {
                return Poll::Ready(Err(crate::Error::Request(*error).into()));
            }
            Project::Deadline(error) => {
                return Poll::Ready(Err(crate::Error::Deadline(*error).into()));
            }
            Project::Admission(storage, waiter) => {
                let port = this.target.port();
                let waiter = waiter.as_ref();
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
                    Ok(response) => {
                        if let Some(slot) = this.target.session() {
                            slot.pending();
                        }
                        response
                    }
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
                phase.set(Phase::Response(mem::raw::Storage::new(())));
                let Project::Response(storage) = phase.project() else {
                    unreachable!("response")
                };
                storage.insert(accepted)
            }
            Project::Response(storage) => {
                let port = this.target.port();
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
                        port.reconnect(*response.token.borrow(), cx.region_token());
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
        drop(response.alarm);
        let output = match result {
            Ok(Some(retained)) => {
                let reply = frame::Reply(retained);
                if let Some(slot) = this.target.session() {
                    let rejected = matches!(reply.value(), crate::value::Event::Error(_));
                    if rejected || !T::MULTI {
                        slot.settle(!rejected);
                    }
                }
                R::try_from(reply).map_err(Into::into)
            }
            Ok(None) => Err(crate::Error::ReplySlotEmpty.into()),
            Err(cause) => Err(cause.into()),
        };
        if T::MULTI && output.is_ok() {
            if response.reply.retire_in(cx.region_token()).is_some() {
                this.target.port().activity.wake_all();
            }
        } else {
            response.reply.retire();
        }
        Poll::Ready(output)
    }
}
