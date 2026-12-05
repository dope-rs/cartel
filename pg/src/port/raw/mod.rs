use crate::port::ready::targets::Candidate;
use dope_fiber::reply::recv::groups::Members;
mod scram;
pub(crate) use scram::Scram;
mod start;
use crate::{
    api,
    port::{
        Instance, Orders, Port, Registration,
        ready::targets::Route,
        replies::{self, groups},
        requests,
        sessions::peers::Sync,
    },
    reply::{Error, Pressure, server::Diagnostic},
};
use cartel_core::reply::{
    self, order, usage,
    recv::{Accepted, attach},
};
use dope::{
    core::executor::task::{context, wait},
    manifold::network::conn::egress,
};
use dope_fiber::reply::retain;
use o3::{
    base::cell::region,
    depot::arena::pool::{self, shared},
    mem::{credit::fair, slot},
};
pub(crate) use start::Start;
use std::{
    marker::PhantomData,
    mem::{self, MaybeUninit},
    pin::Pin,
    ptr,
    task::Poll,
};

pub(crate) fn try_report<'a, 'port, 'd>(
    slot: reply::raw::Failure<'_, 'port, 'd, replies::ReplyFailure<'d>, replies::Tag<'d>>,
    lane: Orders<'port, 'd>,
    report: slot::Occupied<'a, Diagnostic<'d>>,
) -> Result<order::Depth, (usage::Acquire, slot::Occupied<'a, Diagnostic<'d>>)> {
    let amount = usage::Footprint::footprint(&*report);
    // SAFETY: this open end reserves the footprint of this exact diagnostic.
    let (lease, order, end, signal) = match unsafe { slot.try_reserve(amount) } {
        Ok(admitted) => admitted,
        Err(cause) => return Err((cause, report)),
    };
    // SAFETY: transfer the diagnostic and its unchanged charge to the admitted end.
    unsafe {
        end.fail(
            replies::ReplyFailure::Server(report.into_inner()),
            *lease.item(),
        )
    };
    let _ = lease.into_parts();
    Ok(replies::Tag::settle(order.completed(signal), lane))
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
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d>>, N>,
        replies::Tag<'d>,
    );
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
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d>>, 0>,
        replies::Tag<'d>,
    ) {
        observer.write([]);
        ([].into(), replies::Tag::new(batch, boundary))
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
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d>>, 0>,
        replies::Tag<'d>,
    ) {
        observer.write([]);
        ([].into(), replies::Tag::new(batch, self))
    }
}

#[derive(Clone, Copy)]
struct Commands<'d, const N: usize> {
    batch: replies::Batch,
    group: ptr::NonNull<State<'d>>,
}

impl<'d, const N: usize> From<(Commands<'d, N>, usize)> for replies::Tag<'d> {
    fn from((source, index): (Commands<'d, N>, usize)) -> Self {
        Self {
            batch: source.batch,
            kind: if index + 1 == N {
                replies::Kind::Last(index as u32, source.group)
            } else {
                replies::Kind::Group(index as u32, source.group)
            },
        }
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
        retain::Reservation::try_new(lane, self.get_mut().usage()).map_err(attach::Error::Payload)
    }
    fn publish(
        self,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        _: requests::Boundary,
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d>>, N>,
        replies::Tag<'d>,
    ) {
        let commands = Commands::<N> {
            batch,
            group: ptr::NonNull::from(&*self),
        };
        let (observed, owner) = self.freeze_pair();
        observer.write([observed]);
        (
            Members::indexed(commands),
            replies::Tag {
                batch,
                kind: replies::Kind::Sync(owner.into_raw()),
            },
        )
    }
}

pub(crate) union Transfer<F, R> {
    pub(crate) encoded: mem::ManuallyDrop<F>,
    pub(crate) receiving: mem::ManuallyDrop<R>,
}

pub(crate) struct Receiving<'p, 'd, T, O, const N: usize> {
    pub(crate) target: T,
    pub(crate) observer: O,
    pub(crate) terminal: Registration<'p, 'd, N>,
}

/// # Safety
/// This request owns its encoded field with no surviving field loans.
/// Pending and rejection retain it; success installs Receiving in the same value.
pub(crate) unsafe fn register<
    'target,
    'p: 'target,
    'd: 'p,
    I: Instance,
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
                let queue = port
                    .requests
                    .lane(reply::raw::LaneIndex::from_conn(id.lane()));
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
                        let group = match lane.reserve::<N>(token) {
                            Ok(admitted) => admitted,
                            Err(cause) => break 'reply cause,
                        };
                        let origin = *origin;
                        let mode = unsafe { ptr::read(mode) };
                        // SAFETY: publication reuses the encoded union storage, so move its frame first.
                        let frame = unsafe { ptr::read(frame) };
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
                        let (commands, tag) = mode.publish(observer, batch, boundary);
                        let reply = unsafe {
                            &mut *ptr::addr_of_mut!((*output).terminal).cast::<MaybeUninit<_>>()
                        };
                        group
                            .publish(reply, (commands, [Accepted::First]), (tag, [M::ACCEPTED]))
                            .into_uninit();
                        reserved.push_from::<B, 1>(
                            token,
                            slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(frame),
                        );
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
            break 'failed crate::Error::Backpressure {
                inflight: port.responses.inflight(),
                transactions: count,
                cap: port.inflight_limit,
            }
            .into();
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
/// # Safety
/// Receiving owns this initialized group, and its phase must be consumed before polling again.
pub(crate) unsafe fn split<'a, 'p: 'a, 'd: 'p, const N: usize>(
    group: &'a mut Registration<'p, 'd, N>,
) -> (
    Registration<'p, 'd>,
    Members<impl ExactSizeIterator<Item = Registration<'p, 'd>> + 'a, N>,
) {
    let storage = ptr::from_mut(group).cast::<MaybeUninit<Registration<'p, 'd, N>>>();
    reply::raw::Receiver::split(unsafe { slot::raw::Vacant::new(&mut *storage).assume_init() })
}
