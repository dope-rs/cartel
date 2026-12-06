use crate::api::tx::End;
use crate::{
    api::task::lease::Target as _,
    port::{
        self, Instance,
        ready::targets::{Finalizing, Transaction},
        replies::groups,
        requests::Boundary,
    },
    reply::Error,
};
use dope::core::{
    driver::schedule::clock::timer,
    executor::task::{context::Context, wait},
};
use std::{
    mem::ManuallyDrop,
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

type Receiving<'port, 'd, const ID: u8> =
    port::raw::Receiving<'port, 'd, Finalizing<'d, ID>, [groups::raw::Owner<'port, 'd>; 0], 0>;

type Encoded<'port, 'd, const ID: u8> =
    port::raw::Transfer<'port, 'd, Transaction<'d, ID>, &'d [u8], Boundary, Finalizing<'d, ID>, 0>;

#[repr(C, u8)]
pub(super) enum Ending<'port, 'd: 'port, const ID: u8> {
    Done,
    Initial(Transaction<'d, ID>, &'port End<'d>),
    Encoded(Encoded<'port, 'd, ID>),
    Receiving(Receiving<'port, 'd, ID>),
    Settling(Finalizing<'d, ID>, Option<Error<'d, ID>>),
    Rejected(Transaction<'d, ID>, timer::Exhausted),
}

impl<'port, 'd, const ID: u8> Ending<'port, 'd, ID> {
    pub(super) fn encoded(target: Transaction<'d, ID>, end: &End<'d>) -> Self {
        Self::Encoded(port::raw::Transfer {
            encoded: ManuallyDrop::new((target, end.0, end.1)),
        })
    }
    pub(super) fn abort<I: Instance>(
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
                // SAFETY: this variant retains the admitted transaction and its borrowed frame.
                unsafe { encoded.encoded.0 }.abort(port, crate::Error::Closed);
                None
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

    pub(super) fn poll<'app, I: Instance>(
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
                    port, encoded, cx, waiter,
                )
            })?;
            // SAFETY: register consumed the frame and initialized Receiving in its place.
            let entry = unsafe { ManuallyDrop::take(&mut encoded.receiving) };
            unsafe { ptr::write(self, Self::Receiving(entry)) };
            waiter.unregister();
        }
        if let Self::Receiving(active) = self {
            let wake = cx.completion();
            let outcome = ready!(active.terminal.poll_unit(cx.region_token(), Some(wake)));
            let target = active.target;
            // SAFETY: Ready consumes this terminal. Its receiver has no implicit destructor.
            unsafe { ptr::read(&active.terminal) }.retire();
            // SAFETY: the Receiving terminal was retired and its target is Copy.
            unsafe { ptr::write(self, Self::Settling(target, outcome.err().map(Error::from))) };
        }
        Poll::Ready(Ok(()))
    }
}
