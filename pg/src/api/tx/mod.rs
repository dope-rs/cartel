use crate::api::task::finish;
use crate::port::{Instance, Key, Route as _};
use crate::{api, reply::Error};
use api::task::{self, lease};
use api::{request, sql};
use dope::core::executor::task as fiber;
use std::mem;

pub mod control;

type Held<'app, 'port, 'd, I, const ID: u8> =
    lease::Lease<'app, 'port, 'd, I, crate::port::access::Transaction<'d, ID>, ID>;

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

pub struct Builder<'app, 'port: 'app, 'd: 'port, I, const ID: u8 = 0>
where
    I: Instance<Queries: 'd> + 'd,
{
    port: &'port crate::port::Port<'d, I, ID>,
    bound: dope::core::client::Bound<'app, 'd, &'port crate::port::Port<'d, I, ID>>,
    isolation: Isolation,
    access_mode: AccessMode,
    deferral: Deferral,
    timeout: Option<sql::Timeout>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Builder<'app, 'port, 'd, I, ID>
{
    pub fn new(client: api::Client<'app, 'port, 'd, I, ID>) -> Self {
        Self {
            port: client.port,
            bound: client.bound,
            isolation: Isolation::Default,
            access_mode: AccessMode::Default,
            deferral: Deferral::Default,
            timeout: None,
        }
    }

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
    ) -> impl fiber::Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, I, ID>>, Error<'d, ID>>>
    {
        let Self {
            port,
            bound,
            isolation,
            access_mode,
            deferral,
            timeout,
        } = self;
        dope_fiber::fiber!('d => async move {
            let begin = request::Request::begin(isolation, access_mode, deferral);
            let target = task::raw::begin(port, bound, begin).await?;
            let lease = lease::Lease::new(port, bound, target);
            if port.shared.held(lease.target()).is_none() {
                let error = crate::Error::Protocol(crate::protocol::Reason::TransactionLease);
                lease.abort(error);
                return Err(error.into());
            }
            let guard = Guard { lease, name: () };
            if let Some(time) = timeout {
                let port = guard.lease.port;
                let bound = guard.lease.bound.borrow();
                let target = guard.lease.target();
                let request = request::Request::timeout(time);
                task::raw::request::<I, _, api::ExtractUnit<ID>, false, ID>(
                    port, bound, target, request, (), port.deadline,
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

impl<'borrow, 'app: 'borrow, 'port: 'app, 'd: 'port, I, const ID: u8, T, N>
    From<&'borrow Guard<lease::Lease<'app, 'port, 'd, I, T, ID>, N>>
    for api::Client<'borrow, 'port, 'd, I, ID, T>
where
    I: Instance<Queries: 'd> + 'd,
    T: lease::Target<'d, ID> + crate::port::Route<'d, ID>,
{
    fn from(guard: &'borrow Guard<lease::Lease<'app, 'port, 'd, I, T, ID>, N>) -> Self {
        Self {
            port: guard.lease.port,
            bound: guard.lease.bound.borrow(),
            target: guard.lease.target(),
            input: (),
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, T, N>
    Guard<lease::Lease<'app, 'port, 'd, I, T, ID>, N>
where
    T: lease::Target<'d, ID> + crate::port::Route<'d, ID>,
{
    pub fn query(&self) -> api::Client<'_, 'port, 'd, I, ID, T> {
        self.into()
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>>
{
    pub fn commit(self) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish::raw::finish(self.lease, finish::raw::End::Commit)
    }

    pub fn rollback(self) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish::raw::finish(self.lease, finish::raw::End::Rollback)
    }

    /// Commits success or rolls back failure after the operation releases its guard borrow.
    /// Shares `commit` and `rollback` settlement and cancellation, retaining both errors
    /// when an unsuccessful operation is followed by an unsuccessful rollback.
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl fiber::Fiber<'d, Output = Result<T, FinishError<E, Error<'d, ID>>>> {
        let end = match &outcome {
            Ok(_) => finish::raw::End::Commit,
            Err(_) => finish::raw::End::Rollback,
        };
        let finish = finish::raw::finish(self.lease, end);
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
    ) -> impl fiber::Fiber<
        'd,
        Output = Result<Guard<Held<'tx, 'port, 'd, I, ID>, crate::Identifier>, Error<'d, ID>>,
    > {
        let port = self.lease.port;
        let bound = self.lease.bound.borrow();
        let target = self.lease.target();
        dope_fiber::fiber!('d => async move {
            let request = request::Quoted::Savepoint.request(&name);
            let selected = task::raw::request::<I, _, api::ExtractUnit<ID>, true, ID>(
                port, bound, target, request, (), port.deadline,
            ).await?;
            Ok(Guard::named(lease::Lease::new(port, bound, target.pin(selected)), name))
        })
    }

    pub fn cancel_token(&self) -> Option<control::CancelToken<'_, 'd, ID>> {
        let port = self.lease.port;
        let target = self.lease.target().conn;
        let (backend, pid) = Key::cancel(&port.shared, target)?;
        let wake = port.lifecycle.cancel.ready_target()?;
        Some(control::CancelToken {
            lifecycle: &port.lifecycle,
            backend,
            pid,
            wake,
        })
    }
}
