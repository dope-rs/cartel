use std::{
    borrow::Borrow,
    convert::Infallible,
    marker, pin,
    task::{Poll, ready},
};

use cartel_core::{deadline, reply::recv::attach};
use dope::{
    core::driver::{route, schedule::clock::timer},
    manifold::{client::conn, network::conn::egress::NonEmpty},
};
use dope_fiber::task::{self, context, wait};
use o3::{base::cell::region, mem};

use crate::{
    Buffer, ReplyFailure,
    client::{self, conn::Connection},
    port::{self, Input, Pending, routes::slot::Slot, sealed},
    protocol::parser::frame,
    request,
};

pub(crate) mod sessions;

type Id<'d, const ID: u8> = conn::Id<'d, route::KeyTag<ID>>;

pub(super) struct Response<'app, 's, 'd, K, const ID: u8> {
    pub(super) token: K,
    pub(super) reply: port::Admitted<'app, 's, 'd, ID>,
    pub(super) alarm: timer::Alarm<'d>,
}

pub(super) enum Reject<'input, 'd, const ID: u8> {
    Blocked(Input<'input, 'd>, crate::Block),
    Failed(Input<'input, 'd>, crate::Error<'d, ID>),
}

impl<'i, 'd, const ID: u8> Reject<'i, 'd, ID> {
    pub(super) fn exhausted(input: Input<'i, 'd>) -> Self {
        Self::Failed(input, crate::Error::Reply(attach::Error::IdentityExhausted))
    }
}

pub trait Direct<'app, 's: 'app, 'd: 's, const ID: u8>:
    Sized + AsRef<&'app crate::Port<'s, 'd, ID>>
{
}

impl<'app, 's: 'app, 'd: 's, const ID: u8, T: Target<'app, 's, 'd, ID>> Direct<'app, 's, 'd, ID>
    for T
{
}

trait Target<'app, 's: 'app, 'd: 's, const ID: u8>:
    Sized + AsRef<&'app crate::Port<'s, 'd, ID>>
{
    type Token: Borrow<Id<'d, ID>>;

    const MULTI: bool = false;

    fn session(&self) -> Option<&Slot<'app, 'd, ID>> {
        None
    }

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        cx: &mut context::Context<'_, 'd>,
    ) -> Result<Response<'app, 's, 'd, Self::Token, ID>, Reject<'input, 'd, ID>>;
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for &mut Connection<'app, 's, 'd, B, ID>
{
    type Token = Id<'d, ID>;

    fn try_admit<'input>(
        &self,
        input: Input<'input, 'd>,
        cx: &mut context::Context<'_, 'd>,
    ) -> Result<Response<'app, 's, 'd, Self::Token, ID>, Reject<'input, 'd, ID>> {
        let Some(ready) = self.slot.exclusive() else {
            return Err(Reject::Failed(input, crate::Error::Unavailable));
        };
        sessions::pinned(self.as_ref(), (&self.slot, ready), input, cx)
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Target<'app, 's, 'd, ID>
    for client::Redis<'app, 's, 'd, B, ID>
{
    type Token = Id<'d, ID>;

    fn try_admit<'i>(
        &self,
        input: Input<'i, 'd>,
        cx: &mut context::Context<'_, 'd>,
    ) -> Result<Response<'app, 's, 'd, Self::Token, ID>, Reject<'i, 'd, ID>> {
        sealed::shared(*self.port, input, cx)
    }
}

pub(super) fn route_block<'input, 'd, const ID: u8>(
    port: &crate::Port<'_, 'd, ID>,
    input: Input<'input, 'd>,
    region: &region::Token<region::Identity<'d>>,
) -> Reject<'input, 'd, ID> {
    if port.routes.is_active() {
        Reject::Blocked(input, crate::Block::Pool)
    } else if let Some(cause) = port.activity.fatal_cause(region) {
        Reject::Failed(input, cause)
    } else {
        Reject::Blocked(input, crate::Block::Inactive)
    }
}

#[pin_project::pin_project(project = Project)]
enum Phase<'app, 's, 'd, L, K, const ID: u8> {
    Admission(
        mem::raw::Storage<Pending<'d>>,
        #[pin] wait::Waiter<'app, 'd>,
    ),
    Response(mem::raw::Storage<Response<'app, 's, 'd, K, ID>>),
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
    T: AsRef<&'app crate::Port<'s, 'd, ID>>,
{
    target: T,
    #[pin]
    phase: Phase<'app, 's, 'd, L, K, ID>,
    output: marker::PhantomData<fn(R) -> R>,
}

impl<'app, 's, 'd, T, R, const ID: u8> Command<'app, 's, 'd, T, R, ID, ()>
where
    T: AsRef<&'app crate::Port<'s, 'd, ID>>,
{
    pub(crate) fn empty(target: T) -> Self {
        Self::from_phase(target, Phase::Empty(()))
    }
}

impl<'app, 's, 'd, T, R, const ID: u8, L, K> Command<'app, 's, 'd, T, R, ID, L, K>
where
    T: AsRef<&'app crate::Port<'s, 'd, ID>>,
{
    pub(crate) fn rejected(target: T, error: request::Error) -> Self {
        Self::from_phase(target, Phase::Request(error))
    }

    pub(crate) fn new(
        target: T,
        frame: Result<NonEmpty<Buffer>, request::Error>,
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

    fn from_phase(target: T, phase: Phase<'app, 's, 'd, L, K, ID>) -> Self {
        Self {
            target,
            phase,
            output: marker::PhantomData,
        }
    }
}

#[pin_project::pinned_drop]
impl<'app, 's, 'd, T, R, const ID: u8, L, K> PinnedDrop for Command<'app, 's, 'd, T, R, ID, L, K>
where
    T: AsRef<&'app crate::Port<'s, 'd, ID>>,
{
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.project();
        match this.phase.project() {
            Project::Admission(storage, _) => {
                if let Some(input) = storage.occupied() {
                    input.clear();
                    this.target.as_ref().activity.wake_send();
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

impl<'app, 's, 'd, T, R, const ID: u8, L: Empty<R>, K: Borrow<Id<'d, ID>>> task::Fiber<'d>
    for crate::Response<'app, 's, 'd, T, R, ID, L, K>
where
    T: Target<'app, 's, 'd, ID, Token = K>,
    R: TryFrom<frame::Reply<'s, 'app, 'd, ID>>,
    R::Error: Into<ReplyFailure<'app, 'd, ID>>,
{
    type Output = Result<R, ReplyFailure<'app, 'd, ID>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let mut phase = this.phase;
        let (port, response) = match phase.as_mut().project() {
            Project::Empty(empty) => return Poll::Ready(Ok(empty.value())),
            Project::Request(error) => {
                return Poll::Ready(Err(crate::Error::Request(*error).into()));
            }
            Project::Deadline(error) => {
                return Poll::Ready(Err(crate::Error::Deadline(*error).into()));
            }
            Project::Admission(storage, waiter) => {
                let port = *this.target.as_ref();
                let waiter = waiter.as_ref();
                let Some(input) = storage.occupied() else {
                    return Poll::Pending;
                };
                let (input, error) = if port.deadline.poll(&input.get().1, cx).is_ready() {
                    (input, crate::Error::from(port::ADMIT_DUE))
                } else {
                    match this.target.try_admit(input, cx) {
                        Ok(response) => {
                            if let Some(slot) = this.target.session() {
                                slot.pending();
                            }
                            phase.set(Phase::Response(mem::raw::Storage::filled(response, ())));
                            return Poll::Pending;
                        }
                        Err(Reject::Blocked(input, blocked)) => {
                            let Err(wait) = port.activity.dispatch.try_register(waiter, cx) else {
                                return Poll::Pending;
                            };
                            (input, crate::Error::Dispatch { blocked, wait })
                        }
                        Err(Reject::Failed(input, error)) => (input, error),
                    }
                };
                waiter.unregister();
                input.clear();
                port.activity.wake_send();
                return Poll::Ready(Err(error.into()));
            }
            Project::Response(storage) => {
                let port = *this.target.as_ref();
                let Some(response) = storage.occupied() else {
                    return Poll::Pending;
                };
                if port.deadline.poll(&response.get().alarm, cx).is_ready() {
                    let (response, _) = response.take();
                    drop(response.alarm);
                    port.expire(response.reply, *response.token.borrow(), cx.region_token());
                    return Poll::Ready(Err(crate::Error::from(port::REPLY_DUE).into()));
                }
                (port, response)
            }
        };
        let wake = cx.completion();
        let result: Result<_, crate::Error<'d, ID>> = ready!(
            response
                .get()
                .reply
                .poll_node(cx.region_token(), Some(wake))
        );
        let (response, _) = response.take();
        drop(response.alarm);
        let output = (|| {
            let reply = frame::Reply(result?.ok_or(crate::Error::ReplySlotEmpty)?);
            if !T::MULTI
                && let Some(slot) = this.target.session()
            {
                slot.settle(!matches!(reply.value(), crate::value::Event::Error(_)));
            }
            reply.decode().inspect_err(|error| {
                if T::MULTI
                    && matches!(error, ReplyFailure::Server(_))
                    && let Some(slot) = this.target.session()
                {
                    slot.settle(false);
                }
            })
        })();
        port.retire(response.reply, cx.region_token());
        Poll::Ready(output)
    }
}
