use crate::{
    Buffer, Stored,
    client::conn::{Connection, tx},
    port::{ADMIT_DUE, Path, REPLY_DUE},
    protocol::parser::frame::{self, rows::queue_error},
};
use cartel_core::reply::{recv::groups, store, usage::Counted};
use dope::core::driver::{route, schedule::clock::timer};
use dope::manifold::{client::conn, network::conn::egress::NonEmpty};
use dope_fiber::task::{self, context::Continue, context::PollCall, wait};
use o3::mem::slot;
use std::task::{Poll, ready};
use std::{mem::MaybeUninit, ops::ControlFlow, pin::Pin};

type Group<'app, 's, 'd, const N: usize, const ID: u8> = groups::Admitted<
    'app,
    'd,
    Stored<'s, 'd>,
    Counted,
    crate::client::Failure,
    Option<Queued>,
    true,
    0,
    Path<ID>,
    N,
>;
type Receipt<'app, 's, 'd, const N: usize, const ID: u8> =
    <&'app super::Replies<'s, 'd, ID> as store::Replies>::Receipt<N>;

#[derive(Clone, Copy)]
pub(crate) struct Queued;

#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct Submit<'a, 'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8, const N: usize> {
    conn: &'a Connection<'app, 's, 'd, B, ID>,
    lane: Group<'app, 's, 'd, N, ID>,
    alarm: &'a timer::Alarm<'d>,
    input: Option<(
        NonEmpty<Buffer>,
        &'a mut MaybeUninit<Receipt<'app, 's, 'd, N, ID>>,
    )>,
    #[pin]
    wait: wait::Waiter<'app, 'd>,
}

impl<'a, 'app, 's, 'd, B: ?Sized, const ID: u8, const N: usize> Submit<'a, 'app, 's, 'd, B, ID, N> {
    pub(crate) fn new(
        conn: &'a Connection<'app, 's, 'd, B, ID>,
        lane: Group<'app, 's, 'd, N, ID>,
        alarm: &'a timer::Alarm<'d>,
        frame: NonEmpty<Buffer>,
        out: &'a mut MaybeUninit<Receipt<'app, 's, 'd, N, ID>>,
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
    type Output = Result<slot::Occupied<'a, Receipt<'app, 's, 'd, N, ID>>, crate::Error<'d, ID>>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.conn.as_ref();
        if port.deadline.poll(this.alarm, cx).is_ready() {
            return Poll::Ready(Err(ADMIT_DUE.into()));
        }
        let Some(ready) = this.conn.slot.exclusive() else {
            return Poll::Ready(Err(crate::Error::Unavailable));
        };
        let slot = match port.request_lane(this.conn.slot.key).reserve() {
            Ok(slot) => slot,
            Err(cause) => {
                port.activity
                    .dispatch
                    .try_register(this.wait.as_ref(), cx)
                    .map_err(|wait| crate::Error::Dispatch {
                        blocked: crate::Block::Queue(cause),
                        wait,
                    })?;
                return Poll::Pending;
            }
        };
        let (io, issue) = cx.driver().regions_mut();
        let reserved = this.lane.reserve(issue).map_err(crate::Error::Reply)?;
        let Some((frame, out)) = this.input.take() else {
            return Poll::Pending;
        };
        let group = reserved.publish(io, out, ([Some(Queued); N].into(), []), (None, [], None));
        slot.push(io, frame);
        ready.wake();
        Poll::Ready(Ok(group))
    }
}

pub(crate) fn receive<'a, 'app: 'a, 's: 'app, 'd: 's, B: ?Sized, const ID: u8, const N: usize>(
    conn: &Connection<'app, 's, 'd, B, ID>,
    alarm: &'a timer::Alarm<'d>,
    group: slot::Occupied<'a, Receipt<'app, 's, 'd, N, ID>>,
) -> impl task::Fiber<
    'd,
    Output = Result<frame::Reply<'s, 'app, 'd, ID>, tx::Error<crate::ReplyFailure<'app, 'd, ID>>>,
> {
    Replies::<ID, N> {
        port: conn.as_ref(),
        token: conn.slot.connection(),
        alarm,
        cursor: store::Cursor::new(group),
        waiting: false,
    }
}

struct Replies<'a, 'app, 's: 'app, 'd: 's, const ID: u8, const N: usize> {
    port: &'app crate::Port<'s, 'd, ID>,
    alarm: &'a timer::Alarm<'d>,
    token: conn::Id<'d, route::KeyTag<ID>>,
    cursor: store::Cursor<'a, &'app super::Replies<'s, 'd, ID>, N>,
    waiting: bool,
}

impl<const ID: u8, const N: usize> Drop for Replies<'_, '_, '_, '_, ID, N> {
    fn drop(&mut self) {
        self.cursor.retire();
    }
}

impl<'app, 's, 'd, const ID: u8, const N: usize> task::Fiber<'d>
    for Replies<'_, 'app, 's, 'd, ID, N>
{
    type Output =
        Result<frame::Reply<'s, 'app, 'd, ID>, tx::Error<crate::ReplyFailure<'app, 'd, ID>>>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let mut place = MaybeUninit::<Result<_, crate::Error<'d, ID>>>::uninit();
        let wake = cx.completion();
        while let Some((index, current)) = this.cursor.current() {
            let waiting = this.waiting;
            let outcome = if waiting && this.port.deadline.poll(this.alarm, cx).is_ready() {
                this.port
                    .expire(current.take(), this.token, cx.region_token());
                ControlFlow::Continue(Err(crate::Error::from(REPLY_DUE).into()))
            } else {
                if !waiting {
                    this.waiting = true;
                    if index < N && !matches!(cx.try_continue(), Continue::Permit(_)) {
                        return Poll::Pending;
                    }
                }
                ready!(current.poll_take(cx.region_token(), wake, slot::Vacant::new(&mut place),))
                    .map_continue(|done| {
                        done.into_inner()
                            .and_then(|value| {
                                value.map(frame::Reply).ok_or(crate::Error::ReplySlotEmpty)
                            })
                            .map_err(Into::into)
                    })
            };
            this.waiting = false;
            let ControlFlow::Continue(result) = outcome else {
                this.port.activity.wake_send();
                continue;
            };
            if index < N {
                let cause = match result {
                    Ok(wire) => queue_error(wire),
                    Err(cause) => cause,
                };
                return Poll::Ready(Err(tx::Error::Queued { index, cause }));
            }
            return Poll::Ready(result.map_err(tx::Error::Exec));
        }
        Poll::Pending
    }
}
