use crate::{
    api, error,
    port::{
        self, ready,
        requests::Frame,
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
        network::conn::egress::NonEmpty,
    },
};
use o3::{base::cell::region, buffer::pool, depot, mem::slot};
use std::{mem::MaybeUninit, pin::Pin, task::Poll};

pub(crate) struct Storage<'d> {
    pub(in crate::port) queue: queue::Arena<'d, Frame<'d>>,
    pub(crate) frames: pool::Pool,
    pub(in crate::port) controls: pool::Pool,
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
        let span = self
            .controls
            .acquire()
            .ok_or(error::Error::RequestCapacity)?;
        Ok(frame::Buffer::new(span, kind))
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

    pub(crate) fn try_sync<const ID: u8, P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), error::Error> {
        let mut storage = MaybeUninit::uninit();
        let bytes = const { NonEmpty::fixed(encode::COPY_DONE_SYNC) };
        let bytes = slot::raw::Vacant::new(&mut storage).insert(bytes);
        let sync = Ready::try_new(shared, token)?.try_finish()?;
        self.reserve(reply::raw::LaneIndex::from_conn(token.lane()), region)?
            .push_from::<_, 1>(region, bytes);
        sync.commit(shared).wake();
        Ok(())
    }

    pub(crate) fn lane(&self, index: reply::raw::LaneIndex) -> queue::raw::Lane<'_, 'd, Frame<'d>> {
        // SAFETY: callers retain a lane admitted with this request and response storage pair.
        unsafe { queue::raw::Lane::from_index(&self.queue, index) }
    }

    pub(crate) fn drain<const ID: u8, P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        requests: &mut request::Requests<'_, '_, 'd, Frame<'d>, KeyTag<ID>>,
    ) {
        let token = requests.connection();
        let Some((slot, phase)) = shared.connection(token) else {
            return;
        };
        if let Lifecycle::Closing { disposition: fate } = phase {
            // SAFETY: the same generation was observed as Closing immediately above.
            let cause = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
            let reason = cause.close_reason();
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
        shared.reconnect(token, crate::Error::RequestReserve(cause));
        requests.close(close::Directive::cut_retry(crate::error::resource_failure()));
    }
}
