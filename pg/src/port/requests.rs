use std::mem;

use cartel_core::{frame, queue, reply};
use dope::{
    core::driver::route::KeyTag,
    manifold::{
        client::{app::request, close, conn},
        network::connection::egress::{NonEmpty, Queue},
    },
    net::link::egress::{self, data},
};
use o3::{
    base::cell::region,
    buffer::{Residency, pool},
};

use crate::{error, port, protocol::encode};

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
    pub(crate) fn control(&self, kind: frame::Sensitivity) -> Result<frame::Buffer, error::Error> {
        Ok(frame::Buffer::new(try_acquire(&self.controls)?, kind))
    }

    pub(crate) fn request_lane(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> queue::Lane<'_, 'd, Frame<'d>> {
        self.queue_lane(reply::LaneIndex::from_conn(token.lane()))
    }

    pub(crate) fn try_enqueue<B: crate::schema::Wire>(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        bytes: o3::mem::slot::Occupied<'_, NonEmpty<B>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let ready = self.shared.ready(token)?;
        self.reserve_request(token, region)?
            .push_from::<B, 1>(region, bytes);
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
            let failure =
                port::pool::slot::Slot::failure(unsafe { o3::depot::raw::Proof::new(slot) });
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
}

pub(crate) enum Body<'d> {
    Owned(frame::Buffer),
    Borrowed(&'d [u8]),
}

pub(crate) type Complete<'d> = NonEmpty<Frame<'d>>;

#[repr(transparent)]
#[doc(hidden)]
pub struct Frame<'d>(Body<'d>);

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

mod raw {
    use super::*;

    impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID> {
        pub(crate) fn try_sync(
            &self,
            token: conn::Id<'d, KeyTag<ID>>,
            region: &mut region::Token<region::Identity<'d>>,
        ) -> Result<(), error::Error> {
            let mut storage = std::mem::MaybeUninit::uninit();
            let bytes = NonEmpty::try_new(encode::COPY_DONE_SYNC.as_slice())
                .map_err(|rejected| error::Error::RequestLoad(rejected.discard()))?;
            let bytes = o3::mem::slot::raw::Vacant::new(&mut storage).insert(bytes);
            let sync = self.shared.ready(token)?.try_finish()?;
            self.reserve_request(token, region)?
                .push_from::<_, 1>(region, bytes);
            self.shared.commit_sync(sync).wake();
            Ok(())
        }
    }

    // SAFETY: the same span, visible range and resident capacity are retained.
    // Plain adds no clearing action; this is the first mixed-queue representation.
    unsafe impl<'d> o3::mem::raw::Convert<Frame<'d>> for pool::Span {
        fn into(self) -> Frame<'d> {
            Frame(Body::Owned(frame::Buffer::new(
                self,
                frame::Sensitivity::Plain,
            )))
        }
    }

    // SAFETY: the same immutable borrowed range and lifetime are retained, with no resident allocation.
    unsafe impl<'d, 'source: 'd> o3::mem::raw::Convert<Frame<'d>> for &'source [u8] {
        fn into(self) -> Frame<'d> {
            Frame(Body::Borrowed(self))
        }
    }
}
