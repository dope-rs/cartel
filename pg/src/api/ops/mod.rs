use crate::port::Instance;
use crate::{api, port::replies, reply, reply::Error, schema};
use dope_fiber::{abi, wait};
use schema::result;

use api::tx::Guard;
use api::{request, results, task, traits};
use cartel_core::reply::Batch;
use reply::group;
use task::stream::Stream;
use traits::sealed::Sealed;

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

impl<C, R, S> Sealed for Query<C, R, S> {}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    B: ?Sized,
    I: Instance<Queries: 'd> + 'd,
    const ID: u8,
    R,
    S,
> traits::Query<'d, ID> for Query<api::Context<'app, 'port, 'd, B, I, ID>, R, S>
where
    R: Copy + Into<Option<api::Target<'d, ID>>>,
    S: request::Input<'d>,
{
    type Acquired =
        Query<api::Context<'app, 'port, 'd, B, I, ID>, R, request::Acquired<'d>>;

    fn acquire(self) -> impl abi::Fiber<'d, Output = Result<Self::Acquired, Error<'d, ID>>>
    where
        Self: Copy,
    {
        task::raw::Acquire::new(self.client, self.target)
    }

    type Schema = I::Queries;
    type Payload = replies::Payload<'port, 'd>;
    type Batch = Batch<'port, 'd, replies::Row<'d>, replies::ReplyFailure<'d>, replies::Tag<'d>>;
    type Diagnostics = group::Ledger<'port>;

    fn run_one<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = Result<results::Row<Self::Payload, Q::Row>, Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractFirst<Result<_, Error<'d, ID>>>, (), false, ID>::new(
            self.client, self.target, next, clock,
        )
    }

    fn run_group<Q, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
    ) -> impl abi::Fiber<
        'd,
        Output = results::GroupResult<
            'd,
            results::Row<Self::Payload, Q::Row>,
            Self::Diagnostics,
            N,
            ID,
        >,
    > + use<'app, 'port, 'd, B, I, Q, ID, N, R, S>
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

    fn run_first<Q, const SCALAR: bool>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<'d, Output = results::FirstResult<'d, Self::Payload, Q::Row, ID, SCALAR>>
    + use<'app, 'port, 'd, B, I, Q, ID, R, S, SCALAR>
    where
        Q: schema::TypedQuery<Result = result::Rows<SCALAR>>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractFirst<Result<_, Error<'d, ID>>>, (), false, ID>::new(
            self.client, self.target, next, clock,
        )
    }

    fn run_all<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<results::Collection<Self::Batch, Q::Row>, Error<'d, ID>>,
    > + use<'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::typed::<Q, I, true, ID>(self.client.port, params, frame);
        task::raw::Eager::<B, I, R, api::ExtractAll<Q::Row, ID>, (), false, ID>::new(
            self.client, self.target, next, clock,
        )
    }

    fn collect<'p, Q>(
        self,
        params: Q::Params<'p>,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<results::Collection<Self::Batch, Q::Row>, Error<'d, ID>>,
    > + use<'p, 'app, 'port, 'd, B, I, Q, ID, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
    {
        self.input.collect::<B, I, Q, R, ID>(self.client, self.target, params)
    }

    fn run_command<Q, const REQUIRED: bool>(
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
            self.client, self.target, next, clock,
        )
    }

    fn run_stream<Q>(
        self,
        params: Q::Params<'_>,
    ) -> impl traits::Stream<'d, ID, Item = results::Row<Self::Payload, Q::Row>>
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
        Stream::<B, I, R, results::Row<Self::Payload, Q::Row>, ID, false, true>::new(
            client, target, next, clock,
        )
    }

    fn command(
        self,
        sql: &str,
    ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw(sql).encode(self.client.port, frame);
        task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), false, ID>::new(
            self.client, self.target, next, clock,
        )
    }

    fn copy_in(
        self,
        sql: &str,
        data: &[u8],
    ) -> impl abi::Fiber<'d, Output = Result<(), Error<'d, ID>>>
    + use<'app, 'port, 'd, B, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw_extra(sql, request::Extra::CopyIn { data })
            .encode(self.client.port, frame);
        task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), false, ID>::new(
            self.client, self.target, next, clock,
        )
    }

    fn copy_stream(
        self,
        sql: &str,
    ) -> impl traits::Sink<'d, ID> + use<'app, 'port, 'd, B, I, ID, R, S> {
        let req = request::Request::raw_extra(sql, request::Extra::CopyInOpen);
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = req.encode(self.client.port, frame);
        Stream::<B, I, R, (), ID, true, false>::new(
            self.client, self.target, next, clock,
        )
    }

    fn copy_out(
        self,
        sql: &str,
    ) -> impl traits::Stream<'d, ID, Item = Self::Payload>
    + use<'app, 'port, 'd, B, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.client.port.deadline);
        let next = request::Request::raw(sql).encode(self.client.port, frame);
        Stream::<B, I, R, Self::Payload, ID, false, false>::new(
            self.client, self.target, next, clock,
        )
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8, R>
    traits::Notify<'d, ID> for Query<api::Context<'app, 'port, 'd, B, I, ID>, R>
where
    R: Copy + Into<Option<api::Target<'d, ID>>>,
{
    fn dropped(self) -> u64 {
        self.client.port.shared.notifications.dropped()
    }

    fn next(self) -> impl abi::Fiber<'d, Output = Result<reply::Notice<'d>, reply::Error<'d, ID>>> {
        results::Next {
            client: self.client,
            waiter: wait::Waiter::new(),
        }
    }

    fn listen(
        self,
        channel: crate::Identifier,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<
            impl traits::Listener<
                'd,
                ID,
                Schema = Self::Schema,
                Payload = Self::Payload,
                Diagnostics = Self::Diagnostics,
            >,
            reply::Error<'d, ID>,
        >,
    > {
        let target = self.target;
        let next = request::Quoted::Listen.request(&channel).encode(self.client.port, ());
        let opening = task::raw::Eager::<B, I, R, api::ExtractUnit<ID>, (), true, ID>::new(
            self.client, target, next, self.client.port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let lease = opening.await?;
            let target = match target.into() {
                Some(target) => target,
                None => api::Target::new(lease.target()),
            };
            Ok(Guard::named(lease.retarget(target)?, channel))
        })
    }
}
