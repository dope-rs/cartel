use crate::{
    api::tx::control::error::{Error, Failure},
    port::{self, requests::cancel},
};
use dope::{
    core::{
        driver::{route::KeyTag, schedule::ready},
        executor::task::{Fiber, context::PollCall},
    },
    manifold::client::conn,
};
use std::task::Poll;

pub mod error;

/// A backend cancellation capability borrowed from one live transaction.
///
/// The token cannot escape the guard that supplied its connection epoch:
///
pub struct CancelToken<'tx, 'd: 'tx, const ID: u8 = 0> {
    pub(super) lifecycle: &'tx port::Cancel<'d, ID>,
    pub(super) backend: cancel::Bound<'tx, 'd, ID>,
    pub(super) pid: i32,
    pub(super) wake: ready::Target<'d>,
}

impl<'tx, 'd: 'tx, const ID: u8> CancelToken<'tx, 'd, ID> {
    pub fn target(&self) -> conn::Id<'d, KeyTag<ID>> {
        self.backend.target()
    }

    pub fn pid(&self) -> i32 {
        self.pid
    }

    /// Sends the cancel packet on a fresh connection and settles after write.
    /// PostgreSQL sends no response; observe the query for server-side result.
    pub fn cancel(&self) -> Cancel<'tx, 'd, ID> {
        Cancel {
            lifecycle: self.lifecycle,
            backend: self.backend,
            wake: self.wake,
            pending: false,
        }
    }
}

#[must_use = "a cancellation request does nothing unless it is driven"]
pub struct Cancel<'tx, 'd: 'tx, const ID: u8 = 0> {
    lifecycle: &'tx port::Cancel<'d, ID>,
    backend: cancel::Bound<'tx, 'd, ID>,
    wake: ready::Target<'d>,
    pending: bool,
}

impl<const ID: u8> Unpin for Cancel<'_, '_, ID> {}

impl<'tx, 'd: 'tx, const ID: u8> Fiber<'d> for Cancel<'tx, 'd, ID> {
    type Output = Result<(), Error<'tx, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let waiter = cx.completion();
        if !this.pending {
            let payload = match this.backend.try_current(&this.lifecycle.buffer) {
                Ok(payload) => payload,
                Err(error) => {
                    return Poll::Ready(Err(Error {
                        failure: Failure::Backend(error),
                    }));
                }
            };
            if let Err(error) =
                this.lifecycle
                    .cancel
                    .try_reserve(this.backend.target(), payload, waiter)
            {
                return Poll::Ready(Err(Error {
                    failure: Failure::Reserve {
                        backend: this.backend,
                        cause: error,
                    },
                }));
            }
            this.pending = true;
            this.wake.wake();
            return Poll::Pending;
        }
        match this.lifecycle.cancel.poll(this.backend.target(), waiter) {
            Poll::Ready(result) => {
                this.pending = false;
                Poll::Ready(result.map_err(|cause| Error {
                    failure: Failure::Delivery {
                        backend: this.backend,
                        cause,
                    },
                }))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<const ID: u8> Drop for Cancel<'_, '_, ID> {
    fn drop(&mut self) {
        if self.pending {
            self.lifecycle.cancel.abandon(self.backend.target());
            self.wake.wake();
        }
    }
}
