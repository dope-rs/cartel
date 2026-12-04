pub mod cancel;
use crate::{
    api, error,
    port::{
        self, ready,
        sessions::{
            Shared,
            peers::{Lifecycle, Ready, Slot},
        },
    },
    protocol::encode,
};
use cartel_core::{frame, queue, reply};
use dope::{
    core::{
        driver::route::KeyTag,
        executor::task::{context::Context, wait},
    },
    manifold::{
        client::{app::request, close, conn},
        network::conn::egress::{NonEmpty, metadata},
    },
    net::link::egress::{self, data},
};
use o3::{
    base::cell::region,
    buffer::{Residency, pool},
    depot::{self, queue::pool::fair},
    mem::{self, slot},
};
use std::{
    mem::{MaybeUninit, align_of, size_of},
    pin::Pin,
    task::Poll,
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Boundary {
    Close,
    Required,
    Begin,
    Commit,
    Group,
    Open,
    External,
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

pub(crate) fn try_acquire(pool: &pool::Pool) -> Result<pool::Span, error::Error> {
    pool.acquire().ok_or(error::Error::RequestCapacity)
}

pub(crate) fn try_insert<'d>(
    sink: &metadata::Queue<'_, 'd, Frame<'d>>,
    token: &mut region::Token<region::Identity<'d>>,
    frame: NonEmpty<Frame<'d>>,
) -> Result<(), error::Error> {
    sink.try_insert(token, frame).map_err(|rejected| {
        error::Error::RequestEgress(egress::Rejection::Capacity {
            charge: rejected.load.charge(),
            cause: rejected.cause,
        })
    })
}

#[derive(Clone)]
pub(super) struct Plan {
    pub(super) frames: pool::Layout,
    pub(super) controls: pool::Layout,
    pub(super) queue: fair::Plan,
}

pub(crate) struct Storage<'d> {
    pub(super) queue: queue::Arena<'d, Frame<'d>>,
    pub(crate) frames: pool::Pool,
    pub(super) controls: pool::Pool,
}

impl<'d> Storage<'d> {
    pub(crate) fn poll_frame<'a, const ID: u8, P: ready::Policy>(
        &'a self,
        shared: &'a Shared<'d, ID, P>,
        cx: &Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'a, 'd>>,
    ) -> Poll<Result<pool::Span, crate::reply::Error<'d, ID>>> {
        shared.failure().map_or(Ok(()), Err)?;
        if let Some(frame) = self.frames.acquire() {
            waiter.unregister();
            return Poll::Ready(Ok(frame));
        }
        shared
            .signals
            .frames
            .try_register(waiter, cx)
            .map_err(crate::reply::Error::Wait)?;
        Poll::Pending
    }

    pub(crate) fn control(&self, kind: frame::Sensitivity) -> Result<frame::Buffer, error::Error> {
        Ok(frame::Buffer::new(try_acquire(&self.controls)?, kind))
    }

    pub(crate) fn lane(&self, index: reply::raw::LaneIndex) -> queue::Lane<'_, 'd, Frame<'d>> {
        // SAFETY: callers retain a lane admitted with this request and response storage pair.
        queue::Arena::from_source(unsafe { depot::raw::Proof::new((&self.queue, index)) })
    }

    pub(crate) fn try_enqueue<B: api::Wire<'d>, const ID: u8, P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        bytes: slot::Occupied<'_, NonEmpty<B>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let ready = Ready::try_new(shared, token)?;
        self.reserve(reply::raw::LaneIndex::from_conn(token.lane()), region)?
            .push_from::<B, 1>(region, bytes);
        ready.wake();
        Ok(())
    }

    fn reserve(
        &self,
        index: reply::raw::LaneIndex,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<queue::Reservation<'_, 'd, Frame<'d>, usize>, error::Error> {
        let lane = self.lane(index);
        lane.reserve().map_err(|cause| error::Error::RequestQueue {
            queued: lane.weight(token),
            cause,
        })
    }

    pub(crate) fn drain<const ID: u8, P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        requests: &mut request::Requests<'_, '_, 'd, Frame<'d>, KeyTag<ID>>,
    ) {
        let token = requests.connection();
        let Some(slot) = shared.connection(token) else {
            return;
        };
        if let Some(Lifecycle::Closing { disposition: fate }) = slot.phase.get() {
            // SAFETY: the same connection slot remains Closing during this drain turn.
            let failure = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
            let reason = failure.close_reason();
            requests.close(match fate {
                port::Disposition::Reconnect => close::Directive::cut_retry(reason),
                port::Disposition::Permanent => close::Directive::cut_final(reason),
            });
            return;
        }
        let (released, result) = self
            .lane(reply::raw::LaneIndex::from_conn(token.lane()))
            .drain(requests);
        if released {
            shared.signals.egress.notify();
        }
        let Err(cause) = result else {
            return;
        };
        shared.reconnect(token, error::Error::RequestReserve(cause));
        requests.close(close::Directive::cut_retry(error::resource_failure()));
    }

    pub(crate) fn try_sync<const ID: u8, P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let mut storage = MaybeUninit::uninit();
        let bytes = NonEmpty::try_new(encode::COPY_DONE_SYNC.as_slice())
            .map_err(|rejected| error::Error::RequestLoad(rejected.discard()))?;
        let bytes = slot::raw::Vacant::new(&mut storage).insert(bytes);
        let sync = Ready::try_new(shared, token)?.try_finish()?;
        self.reserve(reply::raw::LaneIndex::from_conn(token.lane()), region)?
            .push_from::<_, 1>(region, bytes);
        sync.commit(shared).wake();
        Ok(())
    }
}

pub(crate) enum Body<'d> {
    Owned(frame::Buffer),
    Borrowed(&'d [u8]),
}

#[repr(transparent)]
#[doc(hidden)]
pub struct Frame<'d>(Body<'d>);

impl<'d> Body<'d> {
    pub(crate) fn try_complete(self) -> Result<NonEmpty<Frame<'d>>, error::Error> {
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

const _: () = {
    assert!(size_of::<Frame<'static>>() == size_of::<frame::Buffer>());
    assert!(align_of::<Frame<'static>>() == align_of::<frame::Buffer>());
    assert!(
        size_of::<NonEmpty<Frame<'static>>>()
            == size_of::<Frame<'static>>() + size_of::<egress::Geometry>()
    );
    assert!(size_of::<Option<NonEmpty<Frame<'static>>>>() == size_of::<NonEmpty<Frame<'static>>>());
};

// SAFETY: each variant fixes a contiguous slice and its exact retained charge while borrowed.
unsafe impl<'d> data::raw::Contiguous<'d> for Frame<'d> {}

// SAFETY: the same span, visible range and resident capacity are retained.
// Plain adds no clearing action; this is the first mixed-queue representation.
unsafe impl<'d> mem::raw::Convert<Frame<'d>> for pool::Span {
    fn into(self) -> Frame<'d> {
        Frame(Body::Owned(frame::Buffer::new(
            self,
            frame::Sensitivity::Plain,
        )))
    }
}

// SAFETY: the same immutable range and lifetime are retained, with no resident allocation.
unsafe impl<'d, 'source: 'd> mem::raw::Convert<Frame<'d>> for &'source [u8] {
    fn into(self) -> Frame<'d> {
        Frame(Body::Borrowed(self))
    }
}
