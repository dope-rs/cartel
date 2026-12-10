use crate::port::ready::targets::Candidate;
use dope_fiber::reply::recv::groups::Members;
mod read;
mod scram;
pub(crate) use read::Read;
pub(crate) use scram::Scram;
mod start;
use crate::{
    api::traits,
    port::{
        Instance, Orders, Port, Registration, Responses,
        ready::targets::Route,
        replies::{self, groups},
        requests,
        sessions::peers::Sync,
    },
    reply::{Error, Pressure, server::Diagnostic},
};
use cartel_core::reply::{
    self, order,
    recv::{Accepted, attach},
    usage,
};
use dope::{
    core::{
        driver::route::KeyTag,
        executor::task::{context, wait},
    },
    manifold::client::conn,
};
use o3::{
    buffer::{bytes::bounded, hold, resident::State, storage::Shared},
    depot::{self, capacity},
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

pub(in crate::port) fn physical<'a, 'd, I: Instance, const ID: u8>(
    port: &'a Port<'d, I, ID>,
    lane: conn::Lane<'d, KeyTag<ID>>,
) -> depot::raw::Proof<(&'a Responses<'d>, reply::raw::LaneIndex), capacity::Physical> {
    // SAFETY: this port creates the endpoint and response arena with the same lane extent.
    unsafe { depot::raw::Proof::new((&port.responses, reply::raw::LaneIndex::from_conn(lane))) }
}

pub(in crate::port) fn extent<S: AsRef<[u8]>>(
    row: &replies::Row<S>,
) -> bounded::raw::Input<&[u8], { u32::MAX as usize }> {
    // SAFETY: both Row owners retain the selected frame's original admitted extent.
    unsafe { bounded::raw::Input::new(row.as_slice()) }
}

pub(in crate::port) fn backing<'a, 'd>(
    place: &'a mut MaybeUninit<crate::ReplyRow<'d>>,
) -> &'a mut MaybeUninit<Shared<hold::Owner<'d>>> {
    // SAFETY: the transparent Row and its only field have the same layout.
    unsafe {
        &mut *place
            .as_mut_ptr()
            .cast::<MaybeUninit<Shared<hold::Owner<'d>>>>()
    }
}

pub(crate) fn try_report<'a, 'port, 'd>(
    slot: reply::raw::Failure<'_, 'port, 'd, replies::ReplyFailure<'d>, replies::Tag<'d>>,
    lane: Orders<'port, 'd>,
    report: slot::Occupied<'a, Diagnostic<State<'d>>>,
) -> Result<order::Depth, (usage::Acquire, slot::Occupied<'a, Diagnostic<State<'d>>>)> {
    let amount = usage::Footprint::footprint(&*report);
    // SAFETY: this open end reserves the footprint of this exact diagnostic.
    let (lease, order) = match unsafe { slot.try_reserve(amount) } {
        Ok(admitted) => admitted,
        Err(cause) => return Err((cause, report)),
    };
    let (_, amount) = lease.into_parts();
    // SAFETY: transfer the diagnostic and its unchanged charge to the admitted end.
    let removed = unsafe { order.fail(replies::ReplyFailure::Server(report.into_inner()), amount) };
    Ok(replies::raw::settle(removed, lane))
}

pub(crate) trait Mode<'p, 'd: 'p, const N: usize> {
    type Observer: IntoIterator<Item = groups::raw::Owner<'p, 'd>>;
    type Credit;
    const ACCEPTED: Accepted;
    fn boundary(&self) -> requests::Boundary;
    fn credit(&mut self, lane: Orders<'p, 'd>) -> Result<Self::Credit, attach::Error>;
    fn publish(
        self,
        credit: Self::Credit,
        observer: &mut MaybeUninit<Self::Observer>,
        batch: replies::Batch,
        boundary: requests::Boundary,
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d>>, N>,
        replies::Tag<'d>,
    );
}

trait Single {
    const ACCEPTED: Accepted;
    fn boundary(&self) -> requests::Boundary;
}

impl<X: traits::Sync> Single for PhantomData<fn() -> X> {
    const ACCEPTED: Accepted = X::ACCEPTED;
    fn boundary(&self) -> requests::Boundary {
        X::BOUNDARY
    }
}

impl Single for requests::Boundary {
    const ACCEPTED: Accepted = Accepted::Unit;
    fn boundary(&self) -> Self {
        *self
    }
}

impl<'p, 'd: 'p, S: Single> Mode<'p, 'd, 0> for S {
    type Observer = [groups::raw::Owner<'p, 'd>; 0];
    type Credit = ();
    const ACCEPTED: Accepted = S::ACCEPTED;
    fn boundary(&self) -> requests::Boundary {
        Single::boundary(self)
    }
    fn credit(&mut self, _: Orders<'p, 'd>) -> Result<(), attach::Error> {
        Ok(())
    }
    fn publish(
        self,
        (): (),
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

pub(crate) union Transfer<'p, 'd: 'p, R, B, M: Mode<'p, 'd, N>, A, const N: usize> {
    pub(crate) encoded: mem::ManuallyDrop<(R, B, M)>,
    pub(crate) receiving: mem::ManuallyDrop<Receiving<'p, 'd, A, M::Observer, N>>,
}

pub(crate) struct Receiving<'p, 'd, T, O, const N: usize> {
    pub(crate) target: T,
    pub(crate) observer: O,
    pub(crate) terminal: Registration<'p, 'd, N>,
}

impl<'p, 'd, T: Copy, O, const N: usize> Receiving<'p, 'd, T, O, N> {
    /// # Safety
    /// The owner relinquishes this initialized value and never reads or drops it again.
    pub(crate) unsafe fn take(&mut self) -> (T, O, slot::Occupied<'_, Registration<'p, 'd, N>>) {
        unsafe {
            (
                self.target,
                ptr::read(&self.observer),
                slot::raw::Vacant::new(&mut *(&raw mut self.terminal).cast()).assume_init(),
            )
        }
    }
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
    storage: &mut Transfer<'p, 'd, R, B, M, A, N>,
    cx: &mut context::Context<'_, 'd>,
    waiter: Pin<&wait::Waiter<'target, 'd>>,
) -> Poll<Result<(), Error<'d, ID>>> {
    port.maintain(cx.work(), cx.region_token());
    let core = &port.shared;
    let error = 'failed: {
        if let Some(error) = core.failure() {
            break 'failed error;
        }
        let slot = ptr::from_mut(storage);
        // SAFETY: computing the alternate field address does not read its storage.
        let output =
            unsafe { (&raw mut (*slot).receiving).cast::<Receiving<'p, 'd, A, M::Observer, N>>() };
        // SAFETY: the caller admitted the Encoded phase and no field loan survives registration.
        let (origin, frame, mode) = unsafe { &mut *(*slot).encoded };
        let origin = *origin;
        let boundary = if A::BEGIN {
            requests::Boundary::Begin
        } else {
            mode.boundary()
        };
        let mut selected = match origin.select(core) {
            Ok(selected) => selected,
            Err(target) => break 'failed Error::Pinned(target),
        };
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
                let target = match A::prepare(origin, &ready) {
                    Ok(target) => target,
                    Err(error) => {
                        selected = A::discard(error, view, ready, port, &mut rest);
                        if selected.is_none()
                            && let Some(error) = core.failure()
                        {
                            break 'failed error;
                        }
                        continue 'select;
                    }
                };
                let id = target.connection();
                let change = match sync.try_change(boundary) {
                    Ok(change) => change,
                    Err(error) => break 'failed error.into(),
                };
                let permit = ready.permit(change);
                let batch = permit.current;
                let lane = port.lane(id.lane());
                let queue = port.requests.lane(lane.index());
                let (token, issue) = cx.driver().regions_mut();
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
                    let rejected = 'reply: {
                        let credit = match mode.credit(lane) {
                            Ok(credit) => credit,
                            Err(cause) => break 'reply cause,
                        };
                        let group = match lane.reserve::<N>(issue) {
                            Ok(admitted) => admitted,
                            Err(cause) => break 'reply cause,
                        };
                        let mode = unsafe { ptr::read(mode) };
                        // SAFETY: publication reuses the encoded union storage, so move its frame first.
                        let frame = unsafe { ptr::read(frame) }.into_frame();
                        let observer = unsafe { &mut *(&raw mut (*output).observer).cast() };
                        let (commands, tag) = mode.publish(credit, observer, batch, boundary);
                        let reply = unsafe { &mut *(&raw mut (*output).terminal).cast() };
                        group
                            .publish(
                                token,
                                reply,
                                (commands, [Accepted::First]),
                                (tag, [M::ACCEPTED], None),
                            )
                            .into_uninit();
                        reserved.push(token, frame);
                        unsafe { (&raw mut (*output).target).write(target) };
                        target.commit(view, permit, port, lane.depth(token));
                        waiter.unregister();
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
                None => rest.insert(view.remaining()).next(),
                Some(cursor) => cursor.next(),
            };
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
        if A::BEGIN {
            waiter.unregister();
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
