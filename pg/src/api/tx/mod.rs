use crate::port::Instance;
use crate::{api, reply::Error};
use api::task::{self, lease};
use api::{ops, request, sql};
use dope_fiber::abi;
use finish::{End, Finish};
use std::mem;

pub mod control;
mod finish;

type Held<'app, 'port, 'd, B, I, const ID: u8> =
    lease::Lease<'app, 'port, 'd, B, I, crate::port::pool::access::Transaction<'d, ID>, ID>;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Isolation {
    #[default]
    Default,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum AccessMode {
    #[default]
    Default,
    ReadWrite,
    ReadOnly,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Deferral {
    #[default]
    Default,
    Deferred,
}

pub struct Builder<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8 = 0>
where
    I: Instance<Queries: 'd> + 'd,
{
    pub(super) client: api::Context<'app, 'port, 'd, B, I, ID>,
    pub(super) isolation: Isolation,
    pub(super) access_mode: AccessMode,
    pub(super) deferral: Deferral,
    pub(super) timeout: Option<sql::Timeout>,
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Builder<'app, 'port, 'd, B, I, ID>
{
    pub fn isolation(mut self, level: Isolation) -> Self {
        self.isolation = level;
        self
    }

    pub fn read_only(mut self) -> Self {
        self.access_mode = AccessMode::ReadOnly;
        self
    }

    pub fn read_write(mut self) -> Self {
        self.access_mode = AccessMode::ReadWrite;
        self
    }

    pub fn deferrable(mut self) -> Self {
        self.deferral = Deferral::Deferred;
        self
    }

    pub fn timeout(mut self, time: sql::Timeout) -> Self {
        self.timeout = Some(time);
        self
    }

    pub fn begin(
        self,
    ) -> impl abi::Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, B, I, ID>>, Error<'d, ID>>>
    {
        let client = self.client;
        let begin = request::Begin::new(self.isolation, self.access_mode, self.deferral);
        let timeout = self.timeout;
        dope_fiber::fiber!('d => async move {
            let port = client.port;
            let request = begin.encode(&port.requests);
            let lease = task::raw::Eager::<
                B, I, api::Pooled, api::ExtractUnit<ID>,
                crate::port::pool::access::Transaction<'d, ID>,
                true, ID,
            >::new(client, api::Pooled, request, port.deadline).await?;
            if port.shared.held(lease.target()).is_none() {
                let error = crate::Error::Protocol(crate::protocol::Reason::TransactionLease);
                lease.abort(error);
                return Err(error.into());
            }
            let guard = Guard { lease, name: () };
            if let Some(time) = timeout {
                let client = guard.lease.reborrow();
                let target = guard.lease.target();
                let request = request::Request::timeout(time).encode(client.port, ());
                task::raw::Eager::<B, I, _, api::ExtractUnit<ID>, (), false, ID>::new(
                    client, target, request, client.port.deadline,
                ).await?;
            }
            Ok(guard)
        })
    }
}

#[must_use = "finish the operation to preserve its connection"]
pub struct Guard<L, N = ()> {
    lease: L,
    name: N,
}

/// The operation or transaction finalization failed, retaining both causes
/// when rollback also fails.
#[derive(Debug)]
pub enum FinishError<E, F> {
    Operation(E),
    Commit(F),
    Rollback { operation: E, rollback: F },
}

const _: () = assert!(mem::size_of::<Deferral>() == mem::size_of::<bool>());
const _: () = assert!(mem::align_of::<Deferral>() == mem::align_of::<bool>());

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8, T, N>
    Guard<lease::Lease<'app, 'port, 'd, B, I, T, ID>, N>
where
    T: lease::Target<'d, ID> + crate::api::Route<'d, ID>,
{
    pub fn query(&self) -> ops::Query<api::Context<'_, 'port, 'd, B, I, ID>, T> {
        ops::Query::from_parts(self.lease.reborrow(), self.lease.target())
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Guard<Held<'app, 'port, 'd, B, I, ID>>
{
    pub fn commit(self) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        Finish::new(self.lease, End::Commit)
    }

    pub fn rollback(self) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        Finish::new(self.lease, End::Rollback)
    }

    /// Commits success or rolls back failure after the operation releases its guard borrow.
    /// Shares `commit` and `rollback` settlement and cancellation, retaining both errors
    /// when an unsuccessful operation is followed by an unsuccessful rollback.
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl abi::Fiber<'d, Output = Result<T, FinishError<E, Error<'d, ID>>>> {
        let end = match &outcome {
            Ok(_) => End::Commit,
            Err(_) => End::Rollback,
        };
        let finish = Finish::new(self.lease, end);
        dope_fiber::fiber!('d => async move {
            match (outcome, finish.await) {
                (Ok(value), Ok(())) => Ok(value),
                (Ok(_), Err(error)) => Err(FinishError::Commit(error)),
                (Err(error), Ok(())) => Err(FinishError::Operation(error)),
                (Err(operation), Err(rollback)) => {
                    Err(FinishError::Rollback { operation, rollback })
                }
            }
        })
    }

    pub fn savepoint<'tx>(
        &'tx mut self,
        name: crate::Identifier,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<Guard<Held<'tx, 'port, 'd, B, I, ID>, crate::Identifier>, Error<'d, ID>>,
    > {
        let client = self.lease.reborrow();
        let target = self.lease.target();
        dope_fiber::fiber!('d => async move {
            let request = request::Quoted::Savepoint.request(&name).encode(client.port, ());
            let lease = task::raw::Eager::<B, I, _, api::ExtractUnit<ID>, (), true, ID>::new(
                client, target, request, client.port.deadline,
            ).await?;
            Ok(Guard::named(lease.retarget(target)?, name))
        })
    }

    pub fn cancel_token(&self) -> Option<control::CancelToken<'_, 'd, ID>> {
        let client = self.lease.client();
        let target = self.lease.target().conn;
        let (backend, pid) = client.port.shared.cancel_key(target)?;
        let wake = client.port.lifecycle.cancel.ready_target()?;
        Some(control::CancelToken {
            lifecycle: &client.port.lifecycle,
            backend,
            pid,
            wake,
        })
    }
}
