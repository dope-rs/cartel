use crate::port::Instance;
use crate::{api, port::replies, reply, reply::Error, schema};
use dope_fiber::{abi, wait};
use schema::result;

use api::tx::Guard;
use api::{request, results, task, traits};
use task::stream::Stream;

mod status;

pub use status::Status;

/// A route- and driver-lifetime-branded PostgreSQL operation view.
#[derive(Clone, Copy)]
pub struct Query<C, R = api::Pooled, S = ()> {
    pub(super) client: C,
    pub(super) target: R,
    pub(super) input: S,
}

impl<C, R> Query<C, R> {
    pub(crate) const fn from_parts(client: C, target: R) -> Self {
        Self {
            client,
            target,
            input: (),
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8, R, S>
    Query<api::Context<'app, 'port, 'd, B, I, ID>, R, S>
where
    R: crate::api::Route<'d, ID>,
    S: request::Input<'d>,
{
    pub fn acquire(
        self,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<
            Query<api::Context<'app, 'port, 'd, B, I, ID>, R, request::Acquired<'d>>,
            Error<'d, ID>,
        >,
    >
    where
        Self: Copy,
    {
        task::raw::Acquire::new(self.client, self.target)
    }

    pub fn run_one<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = Result<results::Row<'port, 'd, Q::Row>, Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractFirst<Result<_, Error<'d, ID>>>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn run_group<Q, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
    ) -> impl abi::Fiber<'d, Output = results::GroupResult<'port, 'd, Q::Row, N, ID>>
    + use<'app, 'port, 'd, B, I, Q, ID, N, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let Self {
            client,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(client.port.deadline);
        let next = request::group::<Q, I, ID, N>(client.port, params, frame);
        task::group::Group::new(client, target, next, clock)
    }

    pub fn run_first<Q, const SCALAR: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = results::FirstResult<'port, 'd, Q::Row, ID, SCALAR>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S, SCALAR>
    where
        Q: schema::TypedQuery<Result = result::Rows<SCALAR>>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractFirst<Result<_, Error<'d, ID>>>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn run_all<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = Result<results::Collection<'port, 'd, Q::Row>, Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractAll<Q::Row, ID>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn collect<'p, Q>(
        self,
        params: Q::Params<'p>,
    ) -> impl abi::Fiber<'d, Output = Result<results::Collection<'port, 'd, Q::Row>, Error<'d, ID>>>
    + use<'p, 'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        self.input
            .collect::<B, I, Q, R, ID>(self.client, self.target, params)
    }

    pub fn run_command<Q, const REQUIRED: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S, REQUIRED>
    where
        Q: schema::TypedQuery<Row = (), Result = result::Command>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractUnit<ID, REQUIRED>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn run_stream<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl traits::Stream<'d, ID, Item = results::Row<'port, 'd, Q::Row>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let Self {
            client,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(client.port.deadline);
        let next = request::typed::<Q, I, false, ID>(client.port, params, frame);
        Stream::<B, I, R, results::Row<'port, 'd, Q::Row>, ID, false, true>::new(
            client, target, next, clock,
        )
    }

    pub fn command(
        self,
        sql: &str,
    ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, B, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw(sql).encode(self.client.port, frame);
        task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn copy_in(
        self,
        sql: &str,
        data: &[u8],
    ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, B, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw_extra(sql, request::Extra::CopyIn { data })
            .encode(self.client.port, frame);
        task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), false, ID>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }

    pub fn copy_stream(
        self,
        sql: &str,
    ) -> impl traits::Sink<'d, ID> + use<'app, 'port, 'd, B, I, ID, R, S> {
        let req = request::Request::raw_extra(sql, request::Extra::CopyInOpen);
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = req.encode(self.client.port, frame);
        Stream::<B, I, R, (), ID, true, false>::new(self.client, self.target, next, clock)
    }

    pub fn copy_out(
        self,
        sql: &str,
    ) -> impl traits::Stream<'d, ID, Item = replies::Payload<'port, 'd>>
    + use<'app, 'port, 'd, B, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw(sql).encode(self.client.port, frame);
        Stream::<B, I, R, replies::Payload<'port, 'd>, ID, false, false>::new(
            self.client,
            self.target,
            next,
            clock,
        )
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8, R>
    Query<api::Context<'app, 'port, 'd, B, I, ID>, R>
where
    R: crate::api::Route<'d, ID>,
{
    pub fn dropped(self) -> u64 {
        self.client.port.shared.notifications.dropped()
    }

    pub fn next(
        self,
    ) -> impl abi::Fiber<'d, Output = Result<reply::Notice<'d>, reply::Error<'d, ID>>> {
        results::Next {
            client: self.client,
            waiter: wait::Waiter::new(),
        }
    }

    pub fn listen(
        self,
        channel: crate::Identifier,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<
            Guard<task::lease::Lease<'app, 'port, 'd, B, I, R::Pinned, ID>, crate::Identifier>,
            reply::Error<'d, ID>,
        >,
    > {
        let target = self.target;
        let next = request::Quoted::Listen
            .request(&channel)
            .encode(self.client.port, ());
        let opening = task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), true, ID>::new(
            self.client,
            target,
            next,
            self.client.port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let lease = opening.await?;
            let target = target.pin(lease.target());
            Ok(Guard::named(lease.retarget(target)?, channel))
        })
    }
}
