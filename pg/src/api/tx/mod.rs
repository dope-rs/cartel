use crate::{
    Name, RequestFrame,
    api::{
        self,
        request::{Quoted, Request},
        sql,
        task::{
            lease::{Lease, Target},
            sealed::{Operation, begin, request},
        },
        traits::Sealed,
    },
    port::{
        self, Instance,
        ready::targets::{Route, Transaction},
        requests::{Boundary, cancel},
    },
    protocol::encode::bind,
    reply::Error,
    sql::FinishError,
};
use dope::{
    core::{client::Bound, driver::route::KeyTag},
    manifold::{
        client::conn,
        network::{client::topology::plan, conn::egress::NonEmpty},
    },
};
use dope_fiber::task::Fiber;

pub mod control;

type Held<'app, 'port, 'd, I, const ID: u8> = Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>;
type Named<'app, 'port, 'd, I, T, N, const ID: u8, const LISTEN: bool> =
    Guard<Lease<'app, 'port, 'd, I, T, ID>, N, LISTEN>;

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

#[derive(Clone, Copy)]
pub struct Options {
    pub isolation: Isolation,
    pub access_mode: AccessMode,
    pub deferrable: bool,
    pub timeout: Option<sql::Timeout>,
}

impl Default for Options {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Options {
    pub const DEFAULT: Self = Self {
        isolation: Isolation::Default,
        access_mode: AccessMode::Default,
        deferrable: false,
        timeout: None,
    };

    pub fn begin<'app, 'port, 'd, I: Instance<Queries: 'd>, const ID: u8>(
        self,
        client: api::Client<'app, 'port, 'd, I, ID>,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, I, ID>>, Error<'d, ID>>> {
        self.open::<false, _, ID>(client.port, client.bound)
    }

    pub(super) fn open<
        'app,
        'port: 'app,
        'd,
        const DEFAULT: bool,
        I: Instance<Queries: 'd>,
        const ID: u8,
    >(
        self,
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, I, ID>>, Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            let frame = Request::begin::<I, DEFAULT>(&port.requests.frames, self)?;
            let target = begin(port, bound, frame).await?;
            if port.shared.held(target).is_none() {
                let error = crate::Error::Protocol(crate::protocol::Reason::TransactionLease);
                target.abort::<true>(port, error);
                return Err(error.into());
            }
            let lease = Lease { client: api::Client { port, bound, target, input: () } };
            let guard = Guard { lease, name: () };
            if !DEFAULT && let Some(time) = self.timeout {
                request::<false, _, _, ID>(api::Client::from(&guard), Request::timeout(time)).await?;
            }
            Ok(guard)
        })
    }
}

#[must_use = "finish the operation to preserve its connection"]
pub struct Guard<L, N = (), const LISTEN: bool = false> {
    lease: L,
    name: N,
}

impl<'tx, 'app, 'port, 'd, I, R, N, const ID: u8, const LISTEN: bool>
    From<&'tx Guard<Lease<'app, 'port, 'd, I, R, ID>, N, LISTEN>>
    for api::Client<'tx, 'port, 'd, I, ID, R>
where
    I: Instance<Queries: 'd>,
    R: Target<'d, ID> + Route<'d, ID>,
{
    fn from(guard: &'tx Guard<Lease<'app, 'port, 'd, I, R, ID>, N, LISTEN>) -> Self {
        let client = &guard.lease.client;
        Self {
            bound: client.bound.borrow(),
            ..*client
        }
    }
}

impl<'port, 'd, I: Instance<Queries: 'd>, const ID: u8> Guard<Held<'_, 'port, 'd, I, ID>> {
    pub fn commit(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, COMMIT)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, ROLLBACK)
    }

    /// Commits success or rolls back failure after the operation releases its guard borrow.
    /// Shares `commit` and `rollback` settlement and cancellation, retaining both errors
    /// when an unsuccessful operation is followed by an unsuccessful rollback.
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl Fiber<'d, Output = Result<T, FinishError<E, Error<'d, ID>>>> {
        let end = match &outcome {
            Ok(_) => COMMIT,
            Err(_) => ROLLBACK,
        };
        let finish = finish(self.lease, end);
        dope_fiber::fiber!('d => async move {
            FinishError::settle(outcome, finish.await)
        })
    }

    pub fn savepoint<'tx, N: Name>(
        &'tx mut self,
        name: N,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'tx, 'port, 'd, I, ID>, N>, Error<'d, ID>>> {
        let client = api::Client::from(&*self);
        dope_fiber::fiber!('d => async move {
            opening(client, &name, Quoted::Savepoint).await?;
            Ok(Guard { lease: Lease { client }, name })
        })
    }

    pub fn backend_pid(&self) -> Option<i32> {
        let client = &self.lease.client;
        Some(cancel::Bound::lookup(&client.port.shared, client.target.conn)?.1)
    }

    pub fn cancel_token(&self) -> Option<control::CancelToken<'_, 'd, ID>>
    where
        I: Instance<Installation = plan::Side>,
    {
        let client = &self.lease.client;
        let port = client.port;
        let (backend, pid) = cancel::Bound::lookup(&port.shared, client.target.conn)?;
        Some(control::CancelToken {
            lifecycle: &port.lifecycle,
            backend,
            pid,
            wake: port.lifecycle.cancel.ready_target()?,
        })
    }
}

fn opening<'app, 'port, 'd, I: Instance, R: Route<'d, ID>, N: Name, const ID: u8>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    name: &N,
    verb: Quoted,
) -> impl Fiber<'d, Output = Result<conn::Id<'d, KeyTag<ID>>, Error<'d, ID>>>
+ use<'app, 'port, 'd, I, R, N, ID> {
    match name.try_name() {
        Ok(value) => request::<true, _, _, ID>(client, verb.request(value)),
        Err(error) => Operation::failed(client.port, crate::Error::Identifier(error), ()),
    }
}

pub(super) fn opened<
    'app,
    'port,
    'd,
    I: Instance<Queries: 'd>,
    R: Route<'d, ID>,
    N: Name,
    const LISTEN: bool,
    const ID: u8,
>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    name: N,
    verb: Quoted,
) -> impl Fiber<'d, Output = Result<Named<'app, 'port, 'd, I, R::Pinned, N, ID, LISTEN>, Error<'d, ID>>>
{
    let opening = opening(client, &name, verb);
    dope_fiber::fiber!('d => async move {
        let target = client.target.pin(opening.await?);
        let client = api::Client { port: client.port, bound: client.bound, target, input: () };
        Ok(Guard { lease: Lease { client }, name })
    })
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, T, N: Name, const ID: u8, const LISTEN: bool>
    Named<'app, 'port, 'd, I, T, N, ID, LISTEN>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    fn dispatch(
        &self,
        verb: Quoted,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, T, N, ID, LISTEN>
    {
        request::<false, _, _, ID>(self.lease.client, verb.request(self.name.as_ref()))
    }

    fn close(self, verb: Quoted) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let closing = self.dispatch(verb);
        let lease = self.lease;
        dope_fiber::fiber!('d => async move {
            closing.await?;
            lease.settle();
            Ok(())
        })
    }
}

impl<'d, I: Instance<Queries: 'd>, T, N: Name, const ID: u8> Named<'_, '_, 'd, I, T, N, ID, true>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub fn channel(&self) -> &str {
        self.name.as_ref()
    }

    pub fn unlisten(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        self.close(Quoted::Unlisten)
    }
}

impl<'port, 'd, I: Instance<Queries: 'd>, N: Name, const ID: u8>
    Guard<Held<'_, 'port, 'd, I, ID>, N>
{
    pub fn name(&self) -> &str {
        self.name.as_ref()
    }

    pub fn release(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        self.close(Quoted::ReleaseSavepoint)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let rollback = self.dispatch(Quoted::RollbackToSavepoint);
        dope_fiber::fiber!('d => async move {
            rollback.await?;
            self.dispatch(Quoted::ReleaseSavepoint).await?;
            self.lease.settle();
            Ok(())
        })
    }

    pub fn savepoint<'parent, S: Name>(
        &'parent mut self,
        name: S,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'parent, 'port, 'd, I, ID>, S>, Error<'d, ID>>>
    {
        opened(api::Client::from(&*self), name, Quoted::Savepoint)
    }
}

mod sealed;
use sealed::finish;

type End<'d> = (NonEmpty<&'d [u8]>, Boundary);
const COMMIT: &End<'_> = &(NonEmpty::fixed(bind::COMMIT), Boundary::Commit);
const ROLLBACK: &End<'_> = &(NonEmpty::fixed(bind::ROLLBACK), Boundary::Close);

impl Sealed for &End<'_> {}

impl<'d> api::Wire<'d> for &End<'d> {
    fn into_frame(self) -> NonEmpty<RequestFrame<'d>> {
        self.0.borrowed()
    }
}
