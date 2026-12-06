use crate::{
    Identifier,
    api::{
        self,
        request::{Quoted, Request},
        sql,
        task::{
            lease::{Lease, Target},
            sealed::{begin, request},
        },
    },
    port::{
        self, Instance,
        ready::targets::{Route, Transaction},
        requests::{Boundary, cancel::Key},
    },
    protocol::encode::bind,
    reply::Error,
    sql::FinishError,
};
use dope::{
    core::{client::Bound, driver::route::KeyTag, executor::task::Fiber},
    manifold::{client::conn, network::conn::egress::NonEmpty},
};

pub mod control;

type Held<'app, 'port, 'd, I, const ID: u8> = Lease<'app, 'port, 'd, I, Transaction<'d, ID>, ID>;
type Named<'app, 'port, 'd, I, T, const ID: u8, const LISTEN: bool> =
    Guard<Lease<'app, 'port, 'd, I, T, ID>, Identifier, LISTEN>;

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
            let frame = Request::begin::<DEFAULT>(&port.requests.frames, self)?;
            let target = begin(port, bound, frame).await?;
            let lease = Lease::new(port, bound, target);
            if port.shared.held(lease.target()).is_none() {
                let error = crate::Error::Protocol(crate::protocol::Reason::TransactionLease);
                lease.abort(error);
                return Err(error.into());
            }
            let guard = Guard { lease, name: () };
            if !DEFAULT && let Some(time) = self.timeout {
                let port = guard.lease.port;
                let bound = guard.lease.bound.borrow();
                let target = guard.lease.target();
                request::<I, _, api::ExtractUnit, false, ID>(
                    port, bound, target, Request::timeout(time), (), port.deadline,
                ).await?;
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
        Self {
            port: guard.lease.port,
            bound: guard.lease.bound.borrow(),
            target: guard.lease.target(),
            input: (),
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

    pub fn savepoint<'tx>(
        &'tx mut self,
        name: Identifier,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'tx, 'port, 'd, I, ID>, Identifier>, Error<'d, ID>>>
    {
        let client = api::Client::from(&*self);
        dope_fiber::fiber!('d => async move {
            let selected = opening::<_, _, false, ID>(client, &name).await?;
            Ok(named(client, name, selected))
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

pub(super) fn opening<
    'app,
    'port,
    'd,
    I: Instance,
    R: Route<'d, ID>,
    const LISTEN: bool,
    const ID: u8,
>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    name: &Identifier,
) -> impl Fiber<'d, Output = Result<conn::Id<'d, KeyTag<ID>>, Error<'d, ID>>>
+ use<'app, 'port, 'd, I, R, LISTEN, ID> {
    let verb = if LISTEN {
        Quoted::Listen
    } else {
        Quoted::Savepoint
    };
    request::<I, R, api::ExtractUnit, true, ID>(
        client.port,
        client.bound,
        client.target,
        verb.request(name),
        (),
        client.port.deadline,
    )
}

pub(super) fn opened<
    'app,
    'port,
    'd,
    I: Instance<Queries: 'd>,
    R: Route<'d, ID>,
    const LISTEN: bool,
    const ID: u8,
>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    name: Identifier,
    opening: impl Fiber<'d, Output = Result<conn::Id<'d, KeyTag<ID>>, Error<'d, ID>>>,
) -> impl Fiber<'d, Output = Result<Named<'app, 'port, 'd, I, R::Pinned, ID, LISTEN>, Error<'d, ID>>>
{
    dope_fiber::fiber!('d => async move { Ok(named(client, name, opening.await?)) })
}

fn named<'app, 'port, 'd, I: Instance, R: Route<'d, ID>, const LISTEN: bool, const ID: u8>(
    client: api::Client<'app, 'port, 'd, I, ID, R>,
    name: Identifier,
    selected: conn::Id<'d, KeyTag<ID>>,
) -> Named<'app, 'port, 'd, I, R::Pinned, ID, LISTEN> {
    Guard {
        lease: Lease::new(client.port, client.bound, client.target.pin(selected)),
        name,
    }
}

impl<'app, 'port, 'd, I: Instance<Queries: 'd>, T, const ID: u8, const LISTEN: bool>
    Named<'app, 'port, 'd, I, T, ID, LISTEN>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    fn dispatch(
        &self,
        verb: Quoted,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, T, ID, LISTEN>
    {
        let lease = &self.lease;
        request::<I, _, api::ExtractUnit, false, ID>(
            lease.port,
            lease.bound,
            lease.target(),
            verb.request(&self.name),
            (),
            lease.port.deadline,
        )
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

impl<'d, I: Instance<Queries: 'd>, T, const ID: u8> Named<'_, '_, 'd, I, T, ID, true>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub fn channel(&self) -> &str {
        &self.name
    }

    pub fn unlisten(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        self.close(Quoted::Unlisten)
    }
}

impl<'port, 'd, I: Instance<Queries: 'd>, const ID: u8>
    Guard<Held<'_, 'port, 'd, I, ID>, Identifier>
{
    pub fn name(&self) -> &str {
        &self.name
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

    pub fn savepoint<'parent>(
        &'parent mut self,
        name: Identifier,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'parent, 'port, 'd, I, ID>, Identifier>, Error<'d, ID>>>
    {
        let client = api::Client::from(&*self);
        let opening = opening::<_, _, false, ID>(client, &name);
        opened(client, name, opening)
    }
}

mod sealed;
use sealed::finish;

type End<'d> = (NonEmpty<&'d [u8]>, Boundary);
const COMMIT: &End<'_> = &(NonEmpty::fixed(bind::COMMIT), Boundary::Commit);
const ROLLBACK: &End<'_> = &(NonEmpty::fixed(bind::ROLLBACK), Boundary::Close);
