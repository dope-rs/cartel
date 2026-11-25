use std::{mem, pin::Pin, task::Poll};

use cartel_core::{frame, queue, reply};
use dope::{
    core::driver::route::KeyTag,
    manifold::{
        client::{app::request, close, conn},
        network::connection::egress::{NonEmpty, Queue},
    },
    net::link::egress::{self, data},
};
use dope_fiber::{context, wait};
use o3::{
    base::cell::region,
    buffer::{Residency, pool},
    mem::credit::fair,
};
use port::runtime::ready;
use reply::{order, recv::attach};

use crate::{
    api,
    protocol::runtime::ready::{Grant, Source},
    reply::{Error, Pressure},
};
use crate::{error, port, protocol::encode};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Boundary {
    Close,
    Required,
    Begin,
    Commit,
    Group,
    Open,
    External,
}

const _: () = {
    assert!(mem::size_of::<Boundary>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Boundary>() == mem::align_of::<bool>());
};

pub(crate) fn try_acquire(pool: &pool::Pool) -> Result<pool::Span, error::Error> {
    pool.acquire().ok_or(error::Error::RequestCapacity)
}

pub(crate) type Sink<'a, 'd> = Queue<'a, 'd, Frame<'d>>;

pub(crate) fn try_insert<'d>(
    sink: &Sink<'_, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
    frame: Complete<'d>,
) -> Result<(), error::Error> {
    sink.try_insert(region, frame).map_err(|rejected| {
        error::Error::RequestEgress(egress::Rejection::Capacity {
            charge: rejected.load.charge(),
            cause: rejected.cause,
        })
    })
}

impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID> {
    pub(crate) fn control(
        &self,
        kind: frame::Sensitivity,
    ) -> Result<frame::Buffer, error::Error> {
        Ok(frame::Buffer::new(try_acquire(&self.controls)?, kind))
    }

    pub(crate) fn request_lane(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> queue::Lane<'_, 'd, Frame<'d>> {
        self.queue_lane(reply::LaneIndex::from_conn(token.lane()))
    }

    pub(crate) fn try_enqueue(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        bytes: Complete<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let ready = self.shared.ready(token)?;
        self.reserve_request(token, region)?.push(region, bytes);
        ready.wake();
        Ok(())
    }

    #[inline(always)]
    fn reserve_request(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &region::Token<region::Identity<'d>>,
    ) -> Result<queue::Reservation<'_, 'd, Frame<'d>, usize>, error::Error> {
        let requests = self.request_lane(token);
        requests
            .reserve()
            .map_err(|cause| error::Error::RequestQueue {
                queued: requests.weight(region),
                cause,
            })
    }

    pub(crate) fn drain(
        &self,
        requests: &mut request::Requests<'_, '_, 'd, Frame<'d>, KeyTag<ID>>,
    ) {
        let token = requests.connection();
        let Some(slot) = self.shared.connection(token) else {
            return;
        };
        if let Some(port::pool::slot::Lifecycle::Closing { disposition }) = slot.phase() {
            // SAFETY: the same connection slot remains Closing during this drain turn.
            let failure = port::pool::slot::Slot::failure(unsafe {
                o3::depot::raw::Proof::new(slot)
            });
            let reason = failure.close_reason();
            requests.close(match disposition {
                port::Disposition::Reconnect => close::Directive::cut_retry(reason),
                port::Disposition::Permanent => close::Directive::cut_final(reason),
            });
            return;
        }
        let (released, result) = self.request_lane(token).drain(requests);
        if released {
            self.shared.signals.egress.notify();
        }
        let Err(cause) = result else {
            return;
        };
        self.shared
            .reconnect(token, error::Error::RequestReserve(cause));
        requests.close(close::Directive::cut_retry(error::resource_failure()));
    }

    pub(crate) fn try_sync(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let bytes = Body::Borrowed(encode::COPY_DONE_SYNC).try_complete()?;
        let sync = self.shared.ready(token)?.try_finish()?;
        self.reserve_request(token, region)?.push(region, bytes);
        self.shared.commit_sync(sync).wake();
        Ok(())
    }
}

pub(crate) struct Admission<'port, 'd, const ID: u8, P: ready::Policy> {
    selected: Option<Source<'port, 'd, ID, P>>,
    candidates: Option<ready::Remaining<'port, 'd, ID, P>>,
    pressure: Option<(Pressure, conn::Id<'d, KeyTag<ID>>)>,
    unpinned: bool,
}

impl<'port, 'd, const ID: u8, P: ready::Policy> Admission<'port, 'd, ID, P> {
    fn refused<G: Grant<'port, 'd, ID, P>>(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        source: Source<'port, 'd, ID, P>,
        grant: G,
        cause: Pressure,
    ) {
        let source = grant.rejected(source);
        self.pressure = Some((cause, id));
        self.selected = if !self.unpinned || matches!(cause, Pressure::Full { .. }) {
            None
        } else {
            match source.into_listed() {
                Some(listed) => listed.next(&mut self.candidates).map(Source::Shared),
                None => None,
            }
        };
    }

    pub(crate) fn reject<G: Grant<'port, 'd, ID, P>>(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        source: Source<'port, 'd, ID, P>,
        grant: G,
        cause: attach::Error,
        waiter: Pin<&wait::Waiter<'_, 'd>>,
    ) -> Result<(), Error<'d, ID>> {
        let cause = match cause {
            attach::Error::Full { len, capacity } => Pressure::Full { len, capacity },
            attach::Error::Capacity {
                lane,
                cause: fair::Cause::Exhausted { axis, required, available },
            } => Pressure::Capacity { lane, axis, required, available },
            cause => {
                drop(grant);
                drop(source);
                waiter.unregister();
                return Err(error::Error::Reply(cause).into());
            }
        };
        self.refused(id, source, grant, cause);
        Ok(())
    }
}

impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID> {
    pub(crate) fn admission<'port, 'target>(
        &'port self,
        target: Option<api::Target<'d, ID>>,
        mut cx: Pin<&mut context::Context<'_, 'd>>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Result<Admission<'port, 'd, ID, I::Policy>, Error<'d, ID>>
    where
        'port: 'target,
    {
        self.maintain(cx.as_ref().work(), cx.as_mut().region_token());
        if let Some(error) = self.shared.failure() {
            waiter.unregister();
            return Err(error);
        }
        let selected = match target.as_ref() {
            Some(target) => match self.shared.select(target) {
                Ok(source) => source,
                Err(target) => {
                    waiter.unregister();
                    return Err(Error::Pinned(target));
                }
            },
            None => self.shared.pick().map(Source::Shared),
        };
        Ok(Admission {
            selected,
            candidates: None,
            pressure: None,
            unpinned: target.is_none(),
        })
    }

    pub(crate) fn poll_candidate<'port, 'target, G>(
        &'port self,
        admission: &mut Admission<'port, 'd, ID, I::Policy>,
        boundary: Boundary,
        mut cx: Pin<&mut context::Context<'_, 'd>>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<(
        conn::Id<'d, KeyTag<ID>>,
        Source<'port, 'd, ID, I::Policy>,
        G,
        port::pool::slot::Permit<'port, 'd, ID>,
        queue::Reservation<'port, 'd, Frame<'d>, usize>,
    ), Error<'d, ID>>>
    where
        'port: 'target,
        G: Grant<'port, 'd, ID, I::Policy>,
    {
        let shared = &self.shared;
        let error = 'failed: {
            while let Some(source) = admission.selected.take() {
                let source = match source {
                    Source::Shared(listed)
                        if admission.unpinned
                            && matches!(boundary, Boundary::Group)
                            && !listed.slot().is_synced() =>
                    {
                        admission.selected =
                            listed.next(&mut admission.candidates).map(Source::Shared);
                        continue;
                    }
                    source => source,
                };
                let region = cx.as_mut().region_token();
                let Some((source, grant)) =
                    G::select(source, &mut admission.candidates, self, region)
                else {
                    break;
                };
                let ready = source.ready();
                let id = ready.connection();
                let permit = match ready.try_reply(boundary) {
                    Ok(permit) => permit,
                    Err(error) => break 'failed error.into(),
                };
                let lane = self.request_lane(id);
                match lane.reserve() {
                    Ok(reserved) => {
                        return Poll::Ready(Ok((id, source, grant, permit, reserved)));
                    }
                    Err(fair::Cause::Exhausted { required, available, .. }) => {
                        let cause = Pressure::Queue {
                            queued: lane.weight(region), required, available,
                        };
                        drop(permit);
                        admission.refused(id, source, grant, cause);
                    }
                    Err(cause) => break 'failed error::Error::RequestQueue {
                        queued: lane.weight(region), cause,
                    }.into(),
                }
            }
            if G::TRANSACTION {
                waiter.unregister();
            }
            if admission.pressure.is_none() && admission.unpinned
                && let Some(count) = shared.blocking()
            {
                break 'failed self.backpressure(count).into();
            }
            if G::TRANSACTION && let Some(error) = shared.failure() {
                break 'failed error;
            }
            let registered = match admission.pressure {
                Some((cause, conn)) => shared.signals.egress
                    .try_register(waiter, cx.as_ref())
                    .map_err(|error| Error::Admission { conn, cause, error }),
                None => shared.try_register(waiter, cx.as_ref()).map_err(Error::Wait),
            };
            match registered {
                Ok(()) => return Poll::Pending,
                Err(error) => error,
            }
        };
        waiter.unregister();
        Poll::Ready(Err(error))
    }

    pub(crate) fn publish_request<'port, 'frame, 'target>(
        &'port self,
        source: Source<'port, 'd, ID, I::Policy>,
        permit: port::pool::slot::Permit<'port, 'd, ID>,
        reserved: queue::Reservation<'port, 'd, Frame<'d>, usize>,
        frame: o3::mem::slot::Occupied<'frame, Complete<'d>>,
        depth: order::Depth,
        region: &mut region::Token<region::Identity<'d>>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) where
        'port: 'target,
    {
        reserved.push_from(region, frame);
        let ready = self.shared.commit_sync(permit);
        source.reprioritize(depth);
        ready.wake();
        waiter.unregister();
    }
}


pub(crate) enum Body<'d> {
    Owned(frame::Buffer),
    Borrowed(&'d [u8]),
}

pub(crate) type Complete<'d> = NonEmpty<Frame<'d>>;

#[repr(transparent)]
#[doc(hidden)]
pub struct Frame<'d>(Body<'d>);

impl From<pool::Span> for Body<'_> {
    #[inline]
    fn from(span: pool::Span) -> Self {
        Self::Owned(frame::Buffer::new(span, frame::Sensitivity::Plain))
    }
}

impl<'d> Body<'d> {
    #[inline(always)]
    pub(crate) fn try_complete(self) -> Result<Complete<'d>, error::Error> {
        NonEmpty::try_new(Frame(self))
            .map_err(|rejected| error::Error::RequestLoad(rejected.discard()))
    }
}

impl AsRef<[u8]> for Frame<'_> {
    fn as_ref(&self) -> &[u8] {
        match &self.0 {
            Body::Owned(frame) => frame.as_ref(),
            Body::Borrowed(bytes) => bytes,
        }
    }
}

impl Residency for Frame<'_> {
    fn resident(&self) -> usize {
        match &self.0 {
            Body::Owned(frame) => frame.resident(),
            Body::Borrowed(_) => 0,
        }
    }
}

// SAFETY: each variant fixes a contiguous slice and its exact retained charge
// while borrowed.
unsafe impl<'d> data::raw::Contiguous<'d> for Frame<'d> {}

const _: () = {
    assert!(mem::size_of::<Frame<'static>>() == mem::size_of::<frame::Buffer>());
    assert!(mem::align_of::<Frame<'static>>() == mem::align_of::<frame::Buffer>());
    assert!(
        mem::size_of::<Complete<'static>>()
            == mem::size_of::<Frame<'static>>() + mem::size_of::<egress::Geometry>()
    );
    assert!(mem::size_of::<Option<Complete<'static>>>() == mem::size_of::<Complete<'static>>());
};
