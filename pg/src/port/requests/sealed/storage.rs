use crate::{
    Path, RequestFrame, error,
    port::{
        self, ready,
        sessions::{
            Shared,
            peers::{Lifecycle, Slot},
        },
    },
    protocol::encode::Capacity,
};
use cartel_core::{frame, queue};
use dope::{
    core::driver::route::KeyTag,
    manifold::{
        client::{app::request, close},
        network::conn::egress::NonEmpty,
    },
    net::link::egress::data,
};
use dope_fiber::task::{context::Context, wait};
use o3::{
    buffer::pool::{self, pattern},
    depot::queue::pool::fair::credit::Peers,
};
use std::{pin::Pin, task::Poll};

#[doc(hidden)]
pub struct Buffer<I = ()>(pub(crate) pattern::Slot<pool::Span, Capacity<I>>);

impl<I> Buffer<I> {
    pub(crate) fn erase(self) -> Buffer {
        Buffer(self.0.erase())
    }

    pub(crate) fn into_span(self) -> pool::Span {
        self.0.into_span()
    }
}

#[doc(hidden)]
pub struct Storage<I>(pub(in crate::port) pattern::Slot<pool::Pool, Capacity<I>>);

pub(crate) struct Outbound<'d, I, const ID: u8> {
    pub(in crate::port) queue: Peers<'d, Path<ID>, NonEmpty<RequestFrame<'d>>, usize>,
    pub(crate) frames: Storage<I>,
    pub(in crate::port) controls: pool::Pool,
}

impl<I> Storage<I> {
    pub(crate) fn acquire(&self) -> Result<Buffer<I>, error::Error> {
        self.0
            .acquire()
            .map(Buffer)
            .ok_or(error::Error::RequestCapacity)
    }
}

impl<'d, I, const ID: u8> Outbound<'d, I, ID> {
    pub(crate) fn poll_frame<'a, P: ready::Policy>(
        &'a self,
        shared: &'a Shared<'d, ID, P>,
        cx: &Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'a, 'd>>,
    ) -> Poll<Result<Buffer<I>, crate::reply::Error<'d, ID>>> {
        shared.failure().map_or(Ok(()), Err)?;
        if let Some(frame) = self.frames.0.acquire() {
            return Poll::Ready(Ok(Buffer(frame)));
        }
        shared
            .signals()
            .frames
            .try_register(waiter, cx)
            .map_err(crate::reply::Error::Wait)?;
        Poll::Pending
    }

    pub(crate) fn control(
        &self,
        kind: frame::Sensitivity,
    ) -> Result<data::Frame<frame::Policy>, error::Error> {
        let span = self
            .controls
            .acquire()
            .ok_or(error::Error::RequestCapacity)?;
        Ok(data::Frame::new(span, kind.policy()))
    }

    pub(crate) fn lane(&self, slot: &Slot<'d, ID>) -> queue::Lane<'_, 'd, RequestFrame<'d>> {
        queue::Lane::from(self.queue.binding(slot.lane))
    }

    pub(crate) fn drain<P: ready::Policy>(
        &self,
        shared: &Shared<'d, ID, P>,
        requests: &mut request::Requests<'_, '_, 'd, RequestFrame<'d>, KeyTag<ID>>,
    ) {
        let token = requests.connection();
        let Some((slot, state)) = shared.connection(token) else {
            return;
        };
        if let Lifecycle::Closing {
            disposition: fate,
            cause,
        } = state
        {
            let reason = cause.close_reason();
            requests.close(match fate {
                port::Disposition::Reconnect => close::Directive::cut_retry(reason),
                port::Disposition::Permanent => close::Directive::cut_final(reason),
            });
            return;
        }
        let (released, result) = self.lane(slot).drain(requests);
        if released {
            shared.signals().egress.notify();
        }
        let Err(cause) = result else {
            return;
        };
        shared.reconnect::<true>(token, crate::Error::RequestReserve(cause));
        requests.close(close::Directive::cut_retry(crate::error::resource()));
    }
}
