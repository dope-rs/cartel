use crate::{
    api::{
        self,
        task::sealed::{Received, Single, storage::Storage},
    },
    port::{self, Instance, ready::targets::Route, requests::Boundary},
    reply, schema,
};
use cartel_core::deadline::Start as _;
use dope::{
    core::driver::{
        route::KeyTag,
        schedule::{clock::timer::Alarm, ready::wake::Address},
    },
    manifold::client::conn,
};
use dope_fiber::task::{
    Fiber,
    context::{Context, Continue, PollCall},
    wait::{Registration, Waiter},
};
use o3::{
    depot::queue::links::wait::{self, Inbox, Lane},
    mem::slot::Batch,
};
use std::{array, marker::PhantomData, pin::Pin, task::Poll};

type Notice<'p, 'd> = wait::Watch<'p, Alarm<'d>, Address<'d>>;

enum Event {
    Submit,
    Reply,
    Timeout,
}

trait Query<'port, 'd> {
    type Output;
    fn rearm(self: Pin<&Self>, cx: &Context<'_, 'd>) -> Registration;
    fn poll_due(&self, notice: Pin<&Notice<'port, 'd>>, cx: &mut Context<'_, 'd>) -> Poll<()>;
    fn drive(
        self: Pin<&mut Self>,
        event: Event,
        notice: Pin<&Notice<'port, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Self::Output>;
}

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    X: port::Read<'port, 'd, ID>,
> Query<'port, 'd>
    for Single<'_, 'port, 'd, I, D, X, false, ID, B, (), conn::Id<'d, KeyTag<ID>>, ()>
{
    type Output = Result<X::Output, reply::Error<'d, ID>>;

    fn rearm(self: Pin<&Self>, cx: &Context<'_, 'd>) -> Registration {
        let waiter = self.project_ref().waiter;
        let state = waiter.registration();
        if state == Registration::Active {
            waiter.rearm(cx);
        }
        state
    }

    fn poll_due(&self, notice: Pin<&Notice<'port, 'd>>, cx: &mut Context<'_, 'd>) -> Poll<()> {
        notice
            .alarm(|alarm| self.port.deadline.poll(alarm, cx))
            .unwrap_or(Poll::Pending)
    }

    fn drive(
        self: Pin<&mut Self>,
        event: Event,
        notice: Pin<&Notice<'port, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Self::Output> {
        if matches!(event, Event::Reply) {
            let Some(active) = self.project().state.received() else {
                unreachable!("active")
            };
            return X::read(Received(active), cx);
        }
        let expired = matches!(event, Event::Timeout) || self.poll_due(notice, cx).is_ready();
        let this = self.project();
        let waiter = this.waiter.as_ref();
        if expired {
            notice.unwatch();
            return Self::receive::<true>(this.state, this.port, cx, waiter)
                .map(|admitted| admitted.and(Err(crate::Error::Closed.into())));
        }
        let Poll::Ready(admitted) = Self::receive::<false>(this.state, this.port, cx, waiter)
        else {
            let lane = if this.port.shared.signals().ready.contains(&waiter) {
                Lane::First
            } else {
                Lane::Second
            };
            notice.park(lane);
            return Poll::Pending;
        };
        let mut active = admitted?;
        let Some((ordinal, tag)) = active.complete().tag_mut(cx.region_token()) else {
            return X::read(active, cx);
        };
        tag.watch::<X>(ordinal, notice, &this.port.watches)?;
        Poll::Pending
    }
}

#[pin_project::pin_project(PinnedDrop)]
struct Each<'port, 'd: 'port, F, T, M, const N: usize> {
    #[pin]
    slots: Batch<F, T, Notice<'port, 'd>, N, Inbox<Alarm<'d>, Address<'d>>>,
    queries: M,
}

pub(super) fn collect<'p, 'app, 'port, 'd, I, D, Q, X, const ID: u8, const N: usize>(
    client: api::Client<'app, 'port, 'd, I, ID, D>,
    params: &[Q::Params<'p>; N],
) -> impl Fiber<'d, Output = array::IntoIter<Result<X::Output, reply::Error<'d, ID>>, N>>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    Q: schema::TypedQuery,
    X: port::Read<'port, 'd, ID, Row = Q::Row, Shape = Q::Result>,
{
    let port = client.port;
    Each::<_, _, _, N> {
        slots: Batch::default(),
        queries: params.iter().map(move |param| {
            let encoded = match X::BOUNDARY {
                Boundary::Close | Boundary::Required | Boundary::Group => {
                    api::Frame::typed::<Q, I, true>((), &port.requests.frames, param)
                }
                Boundary::Open | Boundary::Begin | Boundary::Commit => {
                    Err(crate::Error::QueryMetadata)
                }
            };
            let (state, alarm) = match encoded {
                Ok(frame) => match port.deadline.reserve() {
                    Ok(alarm) => (
                        Storage::encoded((client.target, frame, PhantomData), ()),
                        Some(alarm),
                    ),
                    Err(error) => (Storage::failed(crate::Error::Deadline(error)), None),
                },
                Err(error) => (Storage::failed(error), None),
            };
            let job = Single::<_, _, X, false, ID, _, (), conn::Id<'d, KeyTag<ID>>, ()> {
                port,
                state,
                output: (),
                waiter: Waiter::new(),
            };
            (job, alarm)
        }),
    }
}

impl<'port, 'd, F, M, const N: usize> Fiber<'d> for Each<'port, 'd, F, F::Output, M, N>
where
    F: Query<'port, 'd>,
    M: Iterator<Item = (F, Option<Alarm<'d>>)>,
{
    type Output = array::IntoIter<F::Output, N>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (owner, cx) = call.into_parts();
        let mut this = owner.project();
        if this.slots.is_complete() {
            return Poll::Pending;
        }
        let mut first = true;
        let lanes = [Lane::First, Lane::Second];
        let mut pending = lanes.as_slice();
        this.slots.as_ref().context().arm(cx.completion());
        while !this.slots.is_complete() {
            if !first && let Continue::Exhausted = cx.try_continue() {
                return Poll::Pending;
            }
            first = false;
            let (mut slot, event) = if let Some((job, late)) = this.slots.as_mut().published() {
                (job, if late { Event::Timeout } else { Event::Reply })
            } else if let Some(retry) = loop {
                let Some((&lane, rest)) = pending.split_first() else {
                    break None;
                };
                if let Some(mut job) = this.slots.as_mut().waiting(lane) {
                    let (query, notice) = job.parts();
                    if query.as_ref().rearm(cx) == Registration::Vacant {
                        notice.unwatch();
                        break Some(job);
                    }
                }
                pending = rest;
            } {
                (retry, Event::Submit)
            } else if let Some((query, alarm)) = this.queries.next() {
                let Ok(job) = this.slots.as_mut().try_start(query, alarm) else {
                    unreachable!("submitted")
                };
                (job, Event::Submit)
            } else {
                let Some(mut job) = this.slots.as_mut().front() else {
                    continue;
                };
                let (query, notice) = job.parts();
                if query.poll_due(notice, cx).is_pending() {
                    return Poll::Pending;
                }
                pending = lanes.as_slice();
                (job, Event::Timeout)
            };
            let (query, notice) = slot.parts();
            if let Poll::Ready(value) = query.drive(event, notice, cx) {
                notice.finish();
                slot.finish(value);
            }
        }
        let Some(values) = this.slots.take() else {
            unreachable!("batch")
        };
        Poll::Ready(values.into_iter())
    }
}

#[pin_project::pinned_drop]
impl<'port, 'd, F, T, M, const N: usize> PinnedDrop for Each<'port, 'd, F, T, M, N> {
    fn drop(self: Pin<&mut Self>) {
        self.project()
            .slots
            .cancel(|_query, notice| notice.finish());
    }
}
