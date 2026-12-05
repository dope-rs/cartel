use crate::{
    api::{
        self,
        request::{self, Quoted},
        sql,
        task::{
            self,
            lease::{Lease, Target},
        },
    },
    port::{
        self, Instance,
        ready::targets::{Route, Transaction},
        requests::cancel::Key,
    },
    reply::Error,
};
use dope::core::{client::Bound, executor::task::Fiber};
use std::mem;

pub mod control;

type Held<'app, 'port, 'd, I, const ID: u8> = Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>;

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
    I: Instance<Queries: 'd>,
{
    port: &'port port::Port<'d, I, ID>,
    bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    isolation: Isolation,
    access_mode: AccessMode,
    deferral: Deferral,
    timeout: Option<sql::Timeout>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>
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
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, I, ID>>, Error<'d, ID>>> {
        let Self {
            port,
            bound,
            isolation: level,
            access_mode: mode,
            deferral,
            timeout,
        } = self;
        dope_fiber::fiber!('d => async move {
            let begin = request::Request::begin(level, mode, deferral);
            let target = task::raw::begin(port, bound, begin).await?;
            let lease = Lease::new(port, bound, target);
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

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8, T, N>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, N>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub fn query(&self) -> api::Client<'_, 'port, 'd, I, ID, T> {
        api::Client {
            port: self.lease.port,
            bound: self.lease.bound.borrow(),
            target: self.lease.target(),
            input: (),
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>>
{
    pub fn commit(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, End::Commit)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, End::Rollback)
    }

    /// Commits success or rolls back failure after the operation releases its guard borrow.
    /// Shares `commit` and `rollback` settlement and cancellation, retaining both errors
    /// when an unsuccessful operation is followed by an unsuccessful rollback.
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl Fiber<'d, Output = Result<T, FinishError<E, Error<'d, ID>>>> {
        let end = match &outcome {
            Ok(_) => End::Commit,
            Err(_) => End::Rollback,
        };
        let finish = finish(self.lease, end);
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
    ) -> impl Fiber<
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
            Ok(Guard::named(Lease::new(port, bound, target.pin(selected)), name))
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

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, T, const ID: u8>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, crate::Identifier>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub(in crate::api) fn named(
        lease: Lease<'app, 'port, 'd, I, T, ID>,
        name: crate::Identifier,
    ) -> Self {
        Self { lease, name }
    }

    fn dispatch(
        &self,
        request: request::Request<'_>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, T, ID> {
        let target = self.lease.target();
        let port = self.lease.port;
        let bound = self.lease.bound;
        task::raw::request::<I, _, api::ExtractUnit<ID>, false, ID>(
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
        closing: impl Fiber<'d, Output = Result<(), Error<'d, ID>>>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            closing.await?;
            lease.settle();
            Ok(())
        })
    }

    pub fn channel(&self) -> &str {
        &self.name
    }

    pub fn unlisten(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::Unlisten.request(&self.name));
        Self::close(self.lease, closing)
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd>, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>, crate::Identifier>
{
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn release(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::ReleaseSavepoint.request(&self.name));
        Self::close(self.lease, closing)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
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
    ) -> impl Fiber<
        'd,
        Output = Result<Guard<Held<'parent, 'port, 'd, I, ID>, crate::Identifier>, Error<'d, ID>>,
    > {
        let port = self.lease.port;
        let bound = self.lease.bound.borrow();
        let target = self.lease.target();
        let request = Quoted::Savepoint.request(&name);
        let opening = task::raw::request::<I, _, api::ExtractUnit<ID>, true, ID>(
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

mod finish;
use finish::finish;

pub(in crate::api) enum End {
    Commit,
    Rollback,
}
