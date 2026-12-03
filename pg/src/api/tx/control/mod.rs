use super::{Guard, Held};
use crate::port;
use crate::port::Instance;
use crate::{api, reply};
use api::task::lease::{Lease, Target};
use api::request::Quoted;
use crate::port::Route as _;
use dope::core::driver::{route::KeyTag, schedule::ready};
use dope::core::executor::task as fiber;
use dope::core::executor::task::context;
use dope::manifold::client::conn;
use port::keys;
use std::task;

pub mod error;
use error::Error;
use error::Failure;

/// A backend cancellation capability borrowed from one live transaction.
///
/// The token cannot escape the guard that supplied its connection epoch:
///
pub struct CancelToken<'tx, 'd: 'tx, const ID: u8 = 0> {
    pub(super) lifecycle: &'tx port::Cancel<'d, ID>,
    pub(super) backend: keys::Bound<'tx, 'd, ID>,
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
    backend: keys::Bound<'tx, 'd, ID>,
    wake: ready::Target<'d>,
    pending: bool,
}

impl<const ID: u8> Unpin for Cancel<'_, '_, ID> {}

impl<'tx, 'd: 'tx, const ID: u8> fiber::Fiber<'d> for Cancel<'tx, 'd, ID> {
    type Output = Result<(), Error<'tx, 'd, ID>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let waiter = cx.completion();
        if !this.pending {
            let payload = match this.backend.try_current(&this.lifecycle.buffer) {
                Ok(payload) => payload,
                Err(error) => {
                    return task::Poll::Ready(Err(Error {
                        failure: Failure::Backend(error),
                    }));
                }
            };
            if let Err(error) =
                this.lifecycle
                    .cancel
                    .try_reserve(this.backend.target(), payload, waiter)
            {
                return task::Poll::Ready(Err(Error {
                    failure: Failure::Reserve {
                        backend: this.backend,
                        cause: error,
                    },
                }));
            }
            this.pending = true;
            this.wake.wake();
            return task::Poll::Pending;
        }
        match this.lifecycle.cancel.poll(this.backend.target(), waiter) {
            task::Poll::Ready(result) => {
                this.pending = false;
                task::Poll::Ready(result.map_err(|cause| Error {
                    failure: Failure::Delivery {
                        backend: this.backend,
                        cause,
                    },
                }))
            }
            task::Poll::Pending => task::Poll::Pending,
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

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, T, const ID: u8>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, crate::Identifier>
where
    T: Target<'d, ID> + crate::port::Route<'d, ID>,
{
    pub(in crate::api) fn named(
        lease: Lease<'app, 'port, 'd, I, T, ID>,
        name: crate::Identifier,
    ) -> Self {
        Self { lease, name }
    }

    fn dispatch(
        &self,
        request: api::request::Request<'_>,
    ) -> impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>> + use<'app, 'port, 'd, I, T, ID>
    {
        let target = self.lease.target();
        let port = self.lease.port;
        let bound = self.lease.bound;
        api::task::raw::request::<I, _, api::ExtractUnit<ID>, false, ID>(
            port,
            bound,
            target,
            request,
            (),
            port.deadline,
        )
    }

    fn close(
        lease: Lease<'app, 'port, 'd, I, T, ID>,
        closing: impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>>,
    ) -> impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            closing.await?;
            lease.settle();
            Ok(())
        })
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>, crate::Identifier>
{
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn release(self) -> impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::ReleaseSavepoint.request(&self.name));
        Self::close(self.lease, closing)
    }

    pub fn rollback(self) -> impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>> {
        let rollback = self.dispatch(Quoted::RollbackToSavepoint.request(&self.name));
        dope_fiber::fiber!('d => async move {
            rollback.await?;
            self.dispatch(Quoted::ReleaseSavepoint.request(&self.name)).await?;
            self.lease.settle();
            Ok(())
        })
    }

    pub fn savepoint<'parent>(
        &'parent mut self,
        name: crate::Identifier,
    ) -> impl fiber::Fiber<
        'd,
        Output = Result<
            Guard<Held<'parent, 'port, 'd, I, ID>, crate::Identifier>,
            reply::Error<'d, ID>,
        >,
    > {
        let port = self.lease.port;
        let bound = self.lease.bound.borrow();
        let target = self.lease.target();
        let request = Quoted::Savepoint.request(&name);
        let opening = api::task::raw::request::<I, _, api::ExtractUnit<ID>, true, ID>(
            port,
            bound,
            target,
            request,
            (),
            port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let target = target.pin(opening.await?);
            Ok(Guard::named(Lease::new(port, bound, target), name))
        })
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, T, const ID: u8>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, crate::Identifier>
where
    T: Target<'d, ID> + crate::port::Route<'d, ID>,
{
    pub fn channel(&self) -> &str {
        &self.name
    }

    pub fn unlisten(self) -> impl fiber::Fiber<'d, Output = Result<(), reply::Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::Unlisten.request(&self.name));
        Self::close(self.lease, closing)
    }
}
