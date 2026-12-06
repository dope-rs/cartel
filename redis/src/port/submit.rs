use crate::{
    client::conn::{Connection, tx},
    port::{Admitted, Lane},
    protocol::parser::frame::{self, rows::Ack},
    request::encode,
};
use cartel_core::{
    deadline,
    reply::{self, order},
};
use dope::core::{
    driver::{route, schedule::clock::timer},
    executor::task::{
        self,
        context::{Context, Continue, PollCall},
        wait,
    },
};
use dope::manifold::client::conn;
use o3::mem::slot;
use std::{mem::MaybeUninit, pin::Pin, task::Poll};

type Group<'app, 's, 'd, const N: usize> = reply::raw::Group<Lane<'app, 's, 'd>, N>;

#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct Submit<'a, 'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8, const N: usize> {
    conn: &'a Connection<'app, 's, 'd, B, ID>,
    lane: Group<'app, 's, 'd, N>,
    alarm: &'a timer::Alarm<'d>,
    input: Option<(
        encode::Complete,
        &'a mut MaybeUninit<Admitted<'app, 's, 'd, N>>,
    )>,
    #[pin]
    wait: wait::Waiter<'app, 'd>,
}

impl<'a, 'app, 's, 'd, B: ?Sized, const ID: u8, const N: usize> Submit<'a, 'app, 's, 'd, B, ID, N> {
    pub(crate) fn new(
        conn: &'a Connection<'app, 's, 'd, B, ID>,
        lane: Group<'app, 's, 'd, N>,
        alarm: &'a timer::Alarm<'d>,
        frame: encode::Complete,
        out: &'a mut MaybeUninit<Admitted<'app, 's, 'd, N>>,
    ) -> Self {
        Self {
            conn,
            lane,
            alarm,
            input: Some((frame, out)),
            wait: wait::Waiter::new(),
        }
    }
}

#[pin_project::pinned_drop]
impl<B: ?Sized, const ID: u8, const N: usize> PinnedDrop for Submit<'_, '_, '_, '_, B, ID, N> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let Some((frame, _)) = this.input.take() {
            this.conn.as_ref().discard(frame);
        }
    }
}

impl<'a, 'app, 's, 'd, B: ?Sized, const ID: u8, const N: usize> task::Fiber<'d>
    for Submit<'a, 'app, 's, 'd, B, ID, N>
{
    type Output = Result<slot::Occupied<'a, Admitted<'app, 's, 'd, N>>, crate::Error<'d, ID>>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.conn.redis().port;
        let wait = this.wait.as_ref();
        if port.deadline.poll(this.alarm, cx).is_ready() {
            return Poll::Ready(Err(deadline::Elapsed::new(
                deadline::RequestPhase::Admission,
            )
            .into()));
        }
        let Some((token, ready)) = this.conn.target() else {
            return Poll::Ready(Err(crate::Error::Unavailable));
        };
        let slot = match port.request_lane(token).reserve() {
            Ok(slot) => slot,
            Err(cause) => {
                port.activity
                    .try_dispatch(wait, cx)
                    .map_err(|wait| crate::Error::Dispatch {
                        blocked: crate::Block::Queue(cause),
                        wait,
                    })?;
                return Poll::Pending;
            }
        };
        let region = cx.region_token();
        let reserved = this.lane.reserve(region).map_err(crate::Error::Reply)?;
        let Some((frame, out)) = this.input.take() else {
            return Poll::Pending;
        };
        let group = reserved.publish(out, ([(); N].into(), []), ((), []));
        slot.push(region, frame.into());
        wait.unregister();
        ready.wake();
        Poll::Ready(Ok(group))
    }
}

pub(crate) fn receive<'a, 'app: 'a, 's: 'app, 'd: 's, B: ?Sized, const ID: u8, const N: usize>(
    conn: &Connection<'app, 's, 'd, B, ID>,
    alarm: &'a timer::Alarm<'d>,
    group: slot::Occupied<'a, Admitted<'app, 's, 'd, N>>,
) -> impl task::Fiber<
    'd,
    Output = Result<frame::Reply<'s, 'app, 'd, ID>, tx::Error<crate::ReplyFailure<'app, 'd, ID>>>,
> {
    let (terminal, members) = Admitted::<N>::split(group);
    Replies::<_, ID, N> {
        port: *conn.redis().port,
        token: conn.id(),
        alarm,
        queued: members.into_iter(),
        current: None,
        terminal: Some(terminal),
    }
}

struct Replies<
    'a,
    'app,
    's: 'app,
    'd: 's,
    I: ExactSizeIterator<Item = Admitted<'app, 's, 'd>>,
    const ID: u8,
    const N: usize,
> {
    port: &'app crate::Port<'s, 'd, ID>,
    alarm: &'a timer::Alarm<'d>,
    token: conn::Id<'d, route::KeyTag<ID>>,
    queued: I,
    current: Option<Admitted<'app, 's, 'd>>,
    terminal: Option<Admitted<'app, 's, 'd>>,
}

impl<
    'app,
    's,
    'd,
    I: ExactSizeIterator<Item = Admitted<'app, 's, 'd>>,
    const ID: u8,
    const N: usize,
> Replies<'_, 'app, 's, 'd, I, ID, N>
{
    fn advance(&mut self, cx: &Context<'_, 'd>) -> Poll<()> {
        self.current = self.queued.next().or_else(|| self.terminal.take());
        if self.terminal.is_some() && matches!(cx.try_continue(), Continue::Exhausted) {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn failure<E>(&self, cause: E) -> tx::Error<E> {
        match self.terminal {
            Some(_) => tx::Error::Queued {
                index: N - self.queued.len() - 1,
                cause,
            },
            None => tx::Error::Exec(cause),
        }
    }
}

impl<
    'app,
    's,
    'd,
    I: ExactSizeIterator<Item = Admitted<'app, 's, 'd>>,
    const ID: u8,
    const N: usize,
> Drop for Replies<'_, 'app, 's, 'd, I, ID, N>
{
    fn drop(&mut self) {
        for reply in self
            .current
            .take()
            .into_iter()
            .chain(self.queued.by_ref())
            .chain(self.terminal.take())
        {
            reply.retire();
        }
    }
}

impl<
    'app,
    's,
    'd,
    I: ExactSizeIterator<Item = Admitted<'app, 's, 'd>> + Unpin,
    const ID: u8,
    const N: usize,
> task::Fiber<'d> for Replies<'_, 'app, 's, 'd, I, ID, N>
{
    type Output =
        Result<frame::Reply<'s, 'app, 'd, ID>, tx::Error<crate::ReplyFailure<'app, 'd, ID>>>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        if this.current.is_none() && this.advance(cx).is_pending() {
            return Poll::Pending;
        }
        if this.port.deadline.poll(this.alarm, cx).is_ready() {
            if let Some(reply) = this.current.take()
                && matches!(reply.retire_order(cx.region_token()), order::State::Linked)
            {
                this.port.reconnect(this.token, cx.region_token());
            }
            return Poll::Ready(Err(
                this.failure(crate::Error::from(crate::port::RESPONSE_TIMEOUT).into())
            ));
        }
        let wake = cx.completion();
        while let Some(reply) = this.current.take() {
            let Poll::Ready(item) = reply.poll_held(cx.region_token(), Some(wake), ()) else {
                this.current = Some(reply);
                return Poll::Pending;
            };
            reply.retire();
            let value = item
                .and_then(|value| value.map(frame::Reply).ok_or(crate::Error::ReplySlotEmpty))
                .map_err(|cause| this.failure(cause.into()))?;
            if this.terminal.is_none() {
                return Poll::Ready(Ok(value));
            }
            Ack::<true>::try_from(value).map_err(|cause| this.failure(cause))?;
            if this.advance(cx).is_pending() {
                return Poll::Pending;
            }
        }
        Poll::Pending
    }
}
