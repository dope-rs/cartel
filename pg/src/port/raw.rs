use crate::{
    api::{self, task::lease},
    port::{
        self, Candidate, Instance, Listed, Orders, Port, Ready, Route, Sync, ready,
        replies::{self, groups},
        requests,
    },
    reply::{Error, Pressure},
};
use cartel_core::reply::{
    LaneIndex, order,
    recv::{self, Accepted, attach},
    usage,
};
use dope::{
    core::{
        driver::route::KeyTag,
        executor::task::{context, wait},
    },
    manifold::{client::conn, network::conn::egress},
};
use dope_fiber::reply::retain;
use o3::{
    base::{cell::region, num::bounded},
    depot::arena::pool::{self, shared},
    mem::{credit::fair, slot},
};
use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, MaybeUninit},
    pin::Pin,
    ptr,
    task::Poll,
};

pub(crate) trait Start<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>>:
    lease::Target<'d, ID>
{
    type Step;
    type Rejected;
    const BEGIN: bool;
    fn prepare(selected: &R::Selected<'p, P>) -> Result<Self::Step, Self::Rejected>;
    fn discard<I: Instance<Policy = P>>(
        error: Self::Rejected,
        selected: R::Selected<'p, P>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>>;
    fn commit<I: Instance<Policy = P>>(
        origin: R,
        selected: R::Selected<'p, P>,
        step: Self::Step,
        port: &Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    );
}

pub(crate) trait Mode<'p, 'd: 'p, const N: usize> {
    type Observer: IntoIterator<Item = pool::raw::Shared<'p, State<'d>>>;
    type Credit;
    const ACCEPTED: Accepted;
    fn boundary(&self) -> requests::Boundary;
    fn credit(&mut self, lane: Orders<'p, 'd>) -> Result<Self::Credit, attach::Error>;
    fn publish(
        self,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        boundary: requests::Boundary,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    );
    fn member(
        &self,
        _: usize,
        batch: replies::Batch,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    ) {
        tag.write(Some(replies::Tag::new(batch, self.boundary())));
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>> Start<'p, 'd, ID, P, R>
    for conn::Id<'d, KeyTag<ID>>
{
    type Step = ();
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(_: &R::Selected<'p, P>) -> Result<(), Infallible> {
        Ok(())
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: R::Selected<'p, P>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        _: R,
        selected: R::Selected<'p, P>,
        (): (),
        port: &Port<'d, I, ID>,
        id: Self,
        change: Option<Sync>,
        batch: replies::Batch,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        output.write(id);
        selected.ready().commit_sync(&port.shared, change, batch);
        selected.publish(port, depth);
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, api::Pooled>
    for port::Transaction<'d, ID>
{
    type Step = port::Generation;
    type Rejected = ();
    const BEGIN: bool = true;
    fn prepare(selected: &Listed<'p, 'd, ID, P>) -> Result<Self::Step, ()> {
        // SAFETY: Listed retains this exact Shared slot until the synchronous commit.
        unsafe { (*selected.ready.slot.value.get()).sequence }
            .next()
            .ok_or(())
    }
    fn discard<I: Instance<Policy = P>>(
        (): (),
        selected: Listed<'p, 'd, ID, P>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = Listed<'p, 'd, ID, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Listed<'p, 'd, ID, P>> {
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = selected;
        let id = ready.connection();
        ready.slot.phase.set(Some(port::Lifecycle::Ready {
            access: port::Kind::Draining,
            receiving: false,
        }));
        unsafe { port.shared.index.order.remove(index, rank) };
        if ready.slot.is_settled() && port.lane(id.lane()).depth(token).get() == 0 {
            port.shared.reconnect(id, crate::Error::Closed);
        }
        match rest {
            Some(cursor) => cursor.next(),
            None => port.shared.pick(),
        }
    }
    fn commit<I: Instance<Policy = P>>(
        _: api::Pooled,
        selected: Listed<'p, 'd, ID, P>,
        epoch: port::Generation,
        port: &Port<'d, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = selected;
        unsafe { (*ready.slot.value.get()).generation = epoch };
        ready.slot.phase.set(Some(port::Lifecycle::Ready {
            access: port::Kind::Reserved,
            receiving: false,
        }));
        unsafe { core.index.order.remove(index, rank) };
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() + 1) });
        output.write(Self {
            conn,
            generation: epoch,
        });
        ready.commit_sync(core, change, batch);
        ready.wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p>
    Start<'p, 'd, ID, P, port::Transaction<'d, ID>> for port::Finalizing<'d, ID>
{
    type Step = ();
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(_: &Ready<'p, 'd, ID, port::Generation>) -> Result<(), Infallible> {
        Ok(())
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: Ready<'p, 'd, ID, port::Generation>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = Ready<'p, 'd, ID, port::Generation>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Ready<'p, 'd, ID, port::Generation>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        origin: port::Transaction<'d, ID>,
        ready: Ready<'p, 'd, ID, port::Generation>,
        (): (),
        port: &Port<'d, I, ID>,
        _: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        ready.slot.phase.set(Some(port::Lifecycle::Ready {
            access: port::Kind::Finalizing,
            receiving: false,
        }));
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        output.write(port::Finalizing(origin));
        ready.commit_sync(core, change, batch);
        ready.wake();
    }
}

impl<'p, 'd: 'p, X: api::Sync> Mode<'p, 'd, 0> for PhantomData<fn() -> X> {
    type Observer = [pool::raw::Shared<'p, State<'d>>; 0];
    type Credit = ();
    const ACCEPTED: Accepted = X::ACCEPTED;
    fn boundary(&self) -> requests::Boundary {
        X::BOUNDARY
    }
    fn credit(&mut self, _: Orders<'p, 'd>) -> Result<(), attach::Error> {
        Ok(())
    }
    fn publish(
        self,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        boundary: requests::Boundary,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    ) {
        observer.write([]);
        tag.write(Some(replies::Tag::new(batch, boundary)));
    }
}

impl<'p, 'd: 'p> Mode<'p, 'd, 0> for requests::Boundary {
    type Observer = [pool::raw::Shared<'p, State<'d>>; 0];
    type Credit = ();
    const ACCEPTED: Accepted = Accepted::Unit;
    fn boundary(&self) -> Self {
        *self
    }
    fn credit(&mut self, _: Orders<'p, 'd>) -> Result<(), attach::Error> {
        Ok(())
    }
    fn publish(
        self,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        _: requests::Boundary,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    ) {
        observer.write([]);
        tag.write(Some(replies::Tag::new(batch, self)));
    }
}

impl<'p, 'd: 'p, const N: usize> Mode<'p, 'd, N>
    for pool::raw::Unique<'p, shared::Resident<State<'d>>, (), shared::Initialized>
{
    type Observer = [pool::raw::Shared<'p, State<'d>>; 1];
    type Credit = retain::Reservation<'p, 'd>;
    const ACCEPTED: Accepted = Accepted::Unit;
    fn boundary(&self) -> requests::Boundary {
        requests::Boundary::Group
    }
    fn credit(&mut self, lane: Orders<'p, 'd>) -> Result<Self::Credit, attach::Error> {
        lane.try_reserve(self.get_mut().usage())
            .map_err(attach::Error::Payload)
    }
    fn publish(
        self,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        _: requests::Boundary,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    ) {
        let (observed, owner) = self.freeze_pair();
        observer.write([observed]);
        tag.write(Some(replies::Tag {
            batch,
            kind: replies::Kind::Sync(owner.into_raw()),
        }));
    }
    fn member(
        &self,
        index: usize,
        batch: replies::Batch,
        tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
    ) {
        let group = ptr::NonNull::from(&**self);
        tag.write(Some(replies::Tag {
            batch,
            kind: if index + 1 == N {
                replies::Kind::Last(index as u32, group)
            } else {
                replies::Kind::Group(index as u32, group)
            },
        }));
    }
}

pub(crate) union Transfer<F, R> {
    pub(crate) encoded: mem::ManuallyDrop<F>,
    pub(crate) receiving: mem::ManuallyDrop<R>,
}

pub(crate) struct Receiving<'p, 'd, T, O, const N: usize> {
    pub(crate) target: T,
    pub(crate) observer: O,
    pub(crate) commands: [Registration<'p, 'd>; N],
    pub(crate) terminal: Registration<'p, 'd>,
}

/// # Safety
/// This request owns its encoded field with no surviving field loans.
/// Pending and rejection retain it; success installs Receiving in the same value.
pub(crate) unsafe fn register<
    'target,
    'p: 'target,
    'd: 'p,
    I: Instance<Queries: 'd> + 'd,
    R: Route<'d, ID>,
    B: crate::api::Wire<'d>,
    M: Mode<'p, 'd, N>,
    A: Start<'p, 'd, ID, I::Policy, R>,
    const ID: u8,
    const N: usize,
>(
    port: &'p Port<'d, I, ID>,
    storage: &mut Transfer<(R, egress::NonEmpty<B>, M), Receiving<'p, 'd, A, M::Observer, N>>,
    cx: &mut context::Context<'_, 'd>,
    waiter: Pin<&wait::Waiter<'target, 'd>>,
) -> Poll<Result<(), Error<'d, ID>>> {
    let boundary = if A::BEGIN {
        requests::Boundary::Begin
    } else {
        unsafe { (&*storage.encoded).2.boundary() }
    };
    port.maintain(cx.work(), cx.region_token());
    let core = &port.shared;
    let error = 'failed: {
        if let Some(error) = core.failure() {
            break 'failed error;
        }
        let origin = unsafe { (&*storage.encoded).0 };
        let mut selected = match origin.select(port) {
            Ok(selected) => selected,
            Err(target) => break 'failed Error::Pinned(target),
        };
        let storage = ptr::from_mut(&mut *storage);
        let (origin, frame, mode) = unsafe { &mut *(*storage).encoded };
        let mut rest = None;
        let mut pressure = None;
        'select: while let Some(view) = selected {
            'candidate: {
                let ready = view.ready();
                let sync = ready.slot.sync.get();
                if A::BEGIN && matches!(sync, Sync::Automatic(_))
                    || !A::BEGIN
                        && R::POOLED
                        && matches!(boundary, requests::Boundary::Group)
                        && !matches!(sync, Sync::Synced)
                {
                    break 'candidate;
                }
                let step = match A::prepare(&view) {
                    Ok(step) => step,
                    Err(error) => {
                        selected = A::discard(error, view, port, &mut rest, cx.region_token());
                        continue 'select;
                    }
                };
                let id = ready.connection();
                let change = match sync.try_change(boundary) {
                    Ok(change) => change,
                    Err(error) => break 'failed error.into(),
                };
                let batch = ready.slot.batch.get();
                let queue = port.requests.lane(LaneIndex::from_conn(id.lane()));
                let token = cx.region_token();
                let cause = 'attempt: {
                    let reserved = match queue.reserve() {
                        Ok(reserved) => reserved,
                        Err(fair::Cause::Exhausted {
                            required,
                            available: space,
                            ..
                        }) => {
                            break 'attempt Pressure::Queue {
                                queued: queue.weight(token),
                                required,
                                available: space,
                            };
                        }
                        Err(cause) => {
                            break 'failed crate::Error::RequestQueue {
                                queued: queue.weight(token),
                                cause,
                            }
                            .into();
                        }
                    };
                    let lane = port.lane(id.lane());
                    let rejected = 'reply: {
                        let credit = match mode.credit(lane) {
                            Ok(credit) => credit,
                            Err(cause) => break 'reply cause,
                        };
                        let mut slots = MaybeUninit::uninit();
                        let (commands, mut terminal, plan) =
                            match lane.reserve::<N>(token, &mut slots) {
                                Ok(admitted) => admitted,
                                Err(cause) => break 'reply cause,
                            };
                        let origin = *origin;
                        let mode = unsafe { ptr::read(mode) };
                        let frame = unsafe {
                            slot::raw::Vacant::new(
                                &mut *ptr::from_mut(frame)
                                    .cast::<MaybeUninit<egress::NonEmpty<B>>>(),
                            )
                            .assume_init()
                        };
                        reserved.push_from::<B, 1>(token, frame);
                        mem::forget(credit);
                        let output = unsafe {
                            ptr::addr_of_mut!((*storage).receiving).cast::<Receiving<
                                'p,
                                'd,
                                A,
                                M::Observer,
                                N,
                            >>()
                        };
                        let observer = unsafe {
                            &mut *ptr::addr_of_mut!((*output).observer)
                                .cast::<MaybeUninit<M::Observer>>()
                        };
                        let outputs: &mut [MaybeUninit<Registration<'p, 'd>>; N] =
                            unsafe { &mut *ptr::addr_of_mut!((*output).commands).cast() };
                        let mut previous = None;
                        for (index, (mut vacant, output)) in
                            commands.into_iter().zip(outputs.iter_mut()).enumerate()
                        {
                            unsafe {
                                let tag = lane.prepare(&mut vacant, [Accepted::First]);
                                mode.member(index, batch, tag);
                                lane.install::<N>(output, vacant, &plan, &mut previous)
                                    .into_uninit();
                            }
                        }
                        unsafe {
                            let tag = lane.prepare(&mut terminal, [M::ACCEPTED]);
                            mode.publish(observer, batch, boundary, tag);
                            // SAFETY: the original N outputs were each installed above.
                            let commands =
                                &*ptr::from_ref(outputs).cast::<[Registration<'p, 'd>; N]>();
                            lane.append(
                                &mut *ptr::addr_of_mut!((*output).terminal)
                                    .cast::<MaybeUninit<_>>(),
                                terminal,
                                plan,
                                token,
                                commands,
                                previous,
                            )
                            .into_uninit();
                        }
                        let target = unsafe {
                            &mut *ptr::addr_of_mut!((*output).target).cast::<MaybeUninit<A>>()
                        };
                        A::commit(
                            origin,
                            view,
                            step,
                            port,
                            id,
                            change,
                            batch,
                            lane.depth(token),
                            target,
                        );
                        return Poll::Ready(Ok(()));
                    };
                    match rejected {
                        attach::Error::Full { len, capacity } => Pressure::Full { len, capacity },
                        attach::Error::Capacity {
                            lane,
                            cause:
                                fair::Cause::Exhausted {
                                    axis,
                                    required,
                                    available: space,
                                },
                        } => Pressure::Capacity {
                            lane,
                            axis,
                            required,
                            available: space,
                        },
                        cause => break 'failed crate::Error::Reply(cause).into(),
                    }
                };
                pressure = Some((cause, id));
                if !R::POOLED || matches!(cause, Pressure::Full { .. }) {
                    break 'select;
                }
            }
            selected = match &mut rest {
                None => rest.insert(view.remaining(port)).next(),
                Some(cursor) => cursor.next(),
            };
        }
        if A::BEGIN {
            waiter.unregister();
        }
        if pressure.is_none()
            && R::POOLED
            && let Some(count) = core.index.blocking()
        {
            break 'failed port.backpressure(count).into();
        }
        if A::BEGIN
            && let Some(error) = core.failure()
        {
            break 'failed error;
        }
        let parked = match pressure {
            Some((cause, conn)) => core
                .signals
                .egress
                .try_register(waiter, cx)
                .map_err(|error| Error::Admission { conn, cause, error }),
            None => core
                .signals
                .ready
                .try_register(waiter, cx)
                .map_err(Error::Wait),
        };
        match parked {
            Ok(()) => return Poll::Pending,
            Err(error) => error,
        }
    };
    waiter.unregister();
    Poll::Ready(Err(error))
}

type State<'d> = region::Value<region::Identity<'d, 1>, groups::Collector>;
type Registration<'a, 'd> = recv::Registration<
    'a,
    'd,
    replies::Row<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;
