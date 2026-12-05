use crate::{
    api::{task::lease::Target as _, tx::End},
    port::{
        self, Instance,
        ready::targets::{Finalizing, Transaction},
        replies::groups::Collector,
        requests::Boundary,
    },
    reply::Error,
};
use dope::{
    core::{
        driver::schedule::clock::timer,
        executor::task::{context::Context, wait},
    },
    manifold::network::conn::egress::NonEmpty,
};
use o3::{base::cell::region, buffer::pool::Span, depot::arena::pool};
use std::{
    mem::ManuallyDrop,
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

type Receiving<'port, 'd, const ID: u8> = port::raw::Receiving<
    'port,
    'd,
    Finalizing<'d, ID>,
    [pool::raw::Shared<'port, region::Value<region::Identity<'d, 1>, Collector>>; 0],
    0,
>;

#[repr(transparent)]
pub(in crate::api) struct Encoded<'port, 'd: 'port, const ID: u8>(
    port::raw::Transfer<(Transaction<'d, ID>, NonEmpty<Span>, Boundary), Receiving<'port, 'd, ID>>,
);

impl<const ID: u8> Drop for Encoded<'_, '_, ID> {
    fn drop(&mut self) {
        // SAFETY: successful registration replaces this owner without running its destructor.
        unsafe { ManuallyDrop::drop(&mut self.0.encoded) };
    }
}

#[repr(C, u8)]
pub(in crate::api) enum Ending<'port, 'd: 'port, const ID: u8> {
    Done,
    Initial(Transaction<'d, ID>, End),
    Encoded(Encoded<'port, 'd, ID>),
    Receiving(Receiving<'port, 'd, ID>),
    Settling(Finalizing<'d, ID>, Option<Error<'d, ID>>),
    Rejected(Transaction<'d, ID>, timer::Exhausted),
}

impl<'port, 'd: 'port, const ID: u8> Ending<'port, 'd, ID> {
    pub(in crate::api) fn encoded(
        target: Transaction<'d, ID>,
        frame: NonEmpty<Span>,
        boundary: Boundary,
    ) -> Self {
        Self::Encoded(Encoded(port::raw::Transfer {
            encoded: ManuallyDrop::new((target, frame, boundary)),
        }))
    }
    pub(in crate::api) fn abort<I: Instance>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        cause: crate::Error,
    ) -> Option<Error<'d, ID>> {
        let first = match self {
            Self::Initial(target, _) | Self::Rejected(target, _) => {
                target.abort(port, cause);
                None
            }
            Self::Encoded(encoded) => {
                // SAFETY: only an encoded transfer can have this owner.
                let target = unsafe { encoded.0.encoded.0 };
                *self = Self::Done;
                target.abort(port, crate::Error::Closed);
                return None;
            }
            Self::Receiving(entry) => {
                // SAFETY: this transition retires the sole receiver before relinquishing its phase.
                let slot = unsafe { ptr::read(&entry.terminal) };
                if matches!(cause, crate::Error::RequestTimeout(_)) {
                    slot.retire();
                    entry.target.abort(port, cause);
                } else {
                    entry.target.abort(port, cause);
                    slot.retire();
                }
                None
            }
            Self::Settling(target, first) => {
                target.abort(port, cause);
                first.take()
            }
            Self::Done => return None,
        };
        *self = Self::Done;
        first
    }

    pub(in crate::api) fn poll<'app, I: Instance>(
        &mut self,
        port: &'port port::Port<'d, I, ID>,
        waiter: Pin<&wait::Waiter<'app, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), Error<'d, ID>>>
    where
        'port: 'app,
    {
        if let Self::Encoded(encoded) = self {
            // SAFETY: this variant owns the frame; Pending and error keep it for the same owner.
            ready!(unsafe {
                port::raw::register::<I, _, _, _, Finalizing<'d, ID>, ID, 0>(
                    port,
                    &mut encoded.0,
                    cx,
                    waiter,
                )
            })?;
            // SAFETY: register consumed the frame and initialized Receiving in its place.
            // Installing the new variant disarms the old frame destructor.
            let entry = unsafe { ManuallyDrop::take(&mut encoded.0.receiving) };
            unsafe { ptr::write(self, Self::Receiving(entry)) };
            waiter.unregister();
        }
        if let Self::Receiving(active) = self {
            let wake = cx.completion();
            let outcome = ready!(active.terminal.poll_unit(cx.region_token(), Some(wake)));
            let target = active.target;
            // SAFETY: Ready consumes this terminal. Its receiver has no implicit destructor.
            unsafe { ptr::read(&active.terminal) }.retire();
            *self = Self::Settling(target, outcome.err().map(Error::from));
        }
        Poll::Ready(Ok(()))
    }
}
