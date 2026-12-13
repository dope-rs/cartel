use crate::port::ready::targets::Candidate;
use dope_fiber::task::{context, wait};
pub(super) mod read;
pub(super) mod scram;
pub(super) mod start;
use crate::{
    api::{
        task::sealed::storage::{Active, Encoded},
        traits,
    },
    port::{
        Instance, Orders, Owner, Port, Responses,
        ready::targets::Route,
        replies, requests,
        sessions::peers::{Permit, Sync},
    },
    reply::{Error, Pressure},
};
use cartel_core::reply::{
    layout,
    recv::{Accepted, attach},
    store::Pending,
};
use o3::{depot::queue::pool::fair::credit::Members, mem::credit::fair};
use start::Start;
use std::{marker::PhantomData, pin::Pin, task::Poll};

pub(crate) trait Mode<'p, 'd: 'p, const N: usize, const ID: u8> {
    type Observer: Default + IntoIterator<Item = Owner<'p, 'd, ID>>;
    type Credit;
    const ACCEPTED: Accepted;
    fn boundary(&self) -> requests::Boundary;
    fn credit(&mut self, lane: Orders<'p, 'd, ID>) -> Result<Self::Credit, attach::Error>;
    fn publish(
        self,
        credit: Self::Credit,
        batch: replies::Batch,
        boundary: requests::Boundary,
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d, ID>>, N>,
        replies::Tag<'d, ID>,
        Self::Observer,
    );
}

pub(crate) trait Single {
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

impl<'p, 'd: 'p, S: Single, const ID: u8> Mode<'p, 'd, 0, ID> for S {
    type Observer = [Owner<'p, 'd, ID>; 0];
    type Credit = ();
    const ACCEPTED: Accepted = S::ACCEPTED;
    fn boundary(&self) -> requests::Boundary {
        Single::boundary(self)
    }
    fn credit(&mut self, _: Orders<'p, 'd, ID>) -> Result<(), attach::Error> {
        Ok(())
    }
    fn publish(
        self,
        (): (),
        batch: replies::Batch,
        boundary: requests::Boundary,
    ) -> (
        Members<impl DoubleEndedIterator<Item = replies::Tag<'d, ID>>, 0>,
        replies::Tag<'d, ID>,
        Self::Observer,
    ) {
        ([].into(), replies::Tag::new(batch, boundary), [])
    }
}

pub(crate) struct Receiving<'p, 'd, T, const N: usize, const ID: u8, O = [Owner<'p, 'd, ID>; 0]> {
    pub(crate) target: T,
    pub(crate) observer: O,
    pub(crate) terminal: Pending<&'p Responses<'d, ID>, N>,
}

type Registered<'s, 'd, E, T, C, const ID: u8> = Poll<Result<Active<'s, E, T, C>, Error<'d, ID>>>;

impl<'p, 'd: 'p, A, O, const N: usize, const ID: u8> Receiving<'p, 'd, A, N, ID, O> {
    pub(crate) fn register<
        's,
        'target,
        I: Instance,
        R: Route<'d, ID>,
        B: crate::api::Wire<'d>,
        M: Mode<'p, 'd, N, ID, Observer = O>,
        C,
    >(
        port: &'p Port<'d, I, ID>,
        mut encoded: Encoded<'s, (R, B, M), Self, C>,
        cx: &mut context::Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Registered<'s, 'd, (R, B, M), Self, C, ID>
    where
        'p: 'target,
        A: Start<'p, 'd, ID, I::Policy, R>,
    {
        port.maintain(cx.work(), cx.region_token());
        let core = &port.shared;
        let error = 'failed: {
            if let Some(error) = core.failure() {
                break 'failed error;
            }
            let ((origin, _, mode), _) = encoded.0.get_mut();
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
                    let (id, window) = ready.slot.window();
                    let sync = window.sync;
                    if A::BEGIN && matches!(sync, Sync::Automatic(_))
                        || !A::BEGIN
                            && R::POOLED
                            && matches!(boundary, requests::Boundary::Group)
                            && !matches!(sync, Sync::Synced)
                    {
                        break 'candidate;
                    }
                    let target = match A::prepare(origin, id, &ready) {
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
                    let change = match sync.try_change(boundary) {
                        Ok(change) => change,
                        Err(error) => break 'failed error.into(),
                    };
                    let batch = window.batch;
                    let lane = port.responses.lane(ready.slot.lane);
                    let queue = port.requests.lane(ready.slot);
                    let permit = Permit {
                        ready,
                        change,
                        current: batch,
                    };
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
                            let (((_, frame, mode), mate), empty) = encoded.0.take();
                            let frame = frame.into_frame();
                            let (commands, tag, observer) = mode.publish(credit, batch, boundary);
                            let mut active = Active::insert(
                                empty,
                                Self {
                                    target,
                                    observer,
                                    terminal: Pending::new(),
                                },
                                mate,
                            );
                            group.publish_into(
                                token,
                                active.terminal(),
                                (commands, [Accepted::First]),
                                (tag, [M::ACCEPTED], None),
                            );
                            reserved.push(token, frame);
                            target.commit(view, permit, port, lane.depth(token));
                            waiter.unregister();
                            return Poll::Ready(Ok(active));
                        };
                        match rejected {
                            attach::Error::Full { len, capacity } => {
                                Pressure::Full { len, capacity }
                            }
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
                    cap: layout::Entries::new(port.watches.len()),
                }
                .into();
            }
            if A::BEGIN {
                waiter.unregister();
            }
            let parked = match pressure {
                Some((cause, conn)) => core
                    .signals()
                    .egress
                    .try_register(waiter, cx)
                    .map_err(|error| Error::Admission { conn, cause, error }),
                None => core
                    .signals()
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
        drop(encoded.0.withdraw());
        Poll::Ready(Err(error))
    }
}
