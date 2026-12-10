use crate::{
    error,
    port::{
        self, ready,
        requests::Frame,
        sessions::{
            Shared,
            peers::{Lifecycle, Slot},
        },
    },
};
use cartel_core::{frame, queue, reply};
use dope::{
    core::{
        driver::route::KeyTag,
        executor::task::{context::Context, wait},
    },
    manifold::client::{app::request, close},
};
use o3::{buffer::pool, depot};
use std::{marker::PhantomData, pin::Pin, task::Poll};

#[doc(hidden)]
pub struct Buffer<I = ()>(pool::Span, PhantomData<fn(I) -> I>);

impl<I> Buffer<I> {
    pub(crate) fn erase(self) -> Buffer {
        Buffer(self.0, PhantomData)
    }

    pub(crate) fn into_span(self) -> pool::Span {
        self.0
    }
}

#[doc(hidden)]
pub struct Storage<'d, I> {
    pub(in crate::port) instance: PhantomData<fn(I) -> I>,
    pub(in crate::port) queue: queue::Arena<'d, Frame<'d>>,
    pub(in crate::port) frames: pool::Pool,
    pub(in crate::port) controls: pool::Pool,
}

impl<'d, I> Storage<'d, I> {
    pub(crate) fn acquire(&self) -> Result<Buffer<I>, error::Error> {
        self.frames
            .acquire()
            .map(|span| Buffer(span, PhantomData))
            .ok_or(error::Error::RequestCapacity)
    }

    pub(crate) fn poll_frame<'a, const ID: u8, P: ready::Policy>(
        &'a self,
        shared: &'a Shared<'d, ID, P>,
        cx: &Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'a, 'd>>,
    ) -> Poll<Result<Buffer<I>, crate::reply::Error<'d, ID>>> {
        shared.failure().map_or(Ok(()), Err)?;
        if let Some(frame) = self.frames.acquire() {
            return Poll::Ready(Ok(Buffer(frame, PhantomData)));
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
        shared.reconnect::<true>(token, crate::Error::RequestReserve(cause));
        requests.close(close::Directive::cut_retry(crate::error::resource_failure()));
    }
}
