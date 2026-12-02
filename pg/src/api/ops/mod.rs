use crate::port::{Instance, Port};
use crate::{api, port::replies, reply, reply::Error, schema};
use dope::core::executor::task::{self as fiber, wait};
use schema::result;

use api::tx::Guard;
use api::{request, results, task, traits};

mod status;

pub type First<'app, 'port, 'd, I, R, T, const ID: u8, B = o3::buffer::pool::Span> =
    task::raw::Single<
        'app,
        'port,
        'd,
        I,
        R,
        api::ExtractFirst<Result<T, Error<'d, ID>>>,
        false,
        ID,
        B,
    >;

pub type All<'app, 'port, 'd, I, R, T, const ID: u8, B = o3::buffer::pool::Span> =
    task::raw::Single<'app, 'port, 'd, I, R, api::ExtractAll<T, ID>, false, ID, B>;

pub type Command<
    'app,
    'port,
    'd,
    I,
    R,
    const ID: u8,
    const REQUIRED: bool,
    B = o3::buffer::pool::Span,
> = task::raw::Single<'app, 'port, 'd, I, R, api::ExtractUnit<ID, REQUIRED>, false, ID, B>;

pub use task::stream::Stream;

/// A route- and driver-lifetime-branded PostgreSQL operation view.
pub struct Client<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    const ID: u8 = 0,
    R = api::Pooled,
    S = (),
> {
    pub(crate) port: &'port Port<'d, I, ID>,
    pub(crate) bound: dope::core::client::Bound<'app, 'd, &'port Port<'d, I, ID>>,
    pub(crate) target: R,
    pub(crate) input: S,
}

impl<I: Instance, R: Copy, S: Copy, const ID: u8> Copy for Client<'_, '_, '_, I, ID, R, S> {}
impl<I: Instance, R: Copy, S: Copy, const ID: u8> Clone for Client<'_, '_, '_, I, ID, R, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance, const ID: u8, R: Copy, S: Copy>
    From<&Client<'app, 'port, 'd, I, ID, R, S>> for Client<'app, 'port, 'd, I, ID, R, S>
{
    fn from(client: &Self) -> Self {
        *client
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, R, S>
    Client<'app, 'port, 'd, I, ID, R, S>
where
    R: crate::api::Route<'d, ID>,
    S: request::Input<'d>,
{
    pub fn acquire(
        self,
    ) -> impl fiber::Fiber<
        'd,
        Output = Result<Client<'app, 'port, 'd, I, ID, R, request::Acquired<'d>>, Error<'d, ID>>,
    >
    where
        Self: Copy,
    {
        task::raw::Acquire::new(self.port, self.bound, self.target)
    }

    pub fn run_one<Q, GroupPath, ItemPath>(
        self,
        params: Q::Params<'_>,
    ) -> First<
        'app,
        'port,
        'd,
        I,
        R,
        results::Row<'port, 'd, Q::Row>,
        ID,
        <S::Frame as request::Frame>::Body<Q>,
    >
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<
            I,
            R,
            Q,
            GroupPath,
            ItemPath,
            S::Frame,
            api::ExtractFirst<Result<_, Error<'d, ID>>>,
            ID,
        >(self.port, self.bound, self.target, params, frame, clock)
    }

    pub fn run_group<Q, GroupPath, ItemPath, const N: usize>(
        self,
        params: [Q::Params<'_>; N],
    ) -> impl fiber::Fiber<'d, Output = results::GroupResult<'port, 'd, Q::Row, N, ID>>
    + use<'app, 'port, 'd, I, Q, GroupPath, ItemPath, ID, N, R, S>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let Self {
            port,
            bound,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(port.deadline);
        task::raw::group::<I, R, Q, GroupPath, ItemPath, ID, N>(
            port, bound, target, params, frame, clock,
        )
    }

    pub fn run_first<Q, GroupPath, ItemPath, const SCALAR: bool>(
        self,
        params: Q::Params<'_>,
    ) -> First<
        'app,
        'port,
        'd,
        I,
        R,
        Option<results::Row<'port, 'd, Q::Row, SCALAR>>,
        ID,
        <S::Frame as request::Frame>::Body<Q>,
    >
    where
        Q: schema::TypedQuery<Result = result::Rows<SCALAR>>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<
            I,
            R,
            Q,
            GroupPath,
            ItemPath,
            S::Frame,
            api::ExtractFirst<Result<_, Error<'d, ID>>>,
            ID,
        >(self.port, self.bound, self.target, params, frame, clock)
    }

    pub fn run_all<Q, GroupPath, ItemPath>(
        self,
        params: Q::Params<'_>,
    ) -> All<'app, 'port, 'd, I, R, Q::Row, ID, <S::Frame as request::Frame>::Body<Q>>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<I, R, Q, GroupPath, ItemPath, S::Frame, api::ExtractAll<Q::Row, ID>, ID>(
            self.port,
            self.bound,
            self.target,
            params,
            frame,
            clock,
        )
    }

    pub fn run_command<Q, GroupPath, ItemPath, const REQUIRED: bool>(
        self,
        params: Q::Params<'_>,
    ) -> Command<'app, 'port, 'd, I, R, ID, REQUIRED, <S::Frame as request::Frame>::Body<Q>>
    where
        Q: schema::TypedQuery<Row = (), Result = result::Command>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        task::raw::typed::<I, R, Q, GroupPath, ItemPath, S::Frame, api::ExtractUnit<ID, REQUIRED>, ID>(
            self.port,
            self.bound,
            self.target,
            params,
            frame,
            clock,
        )
    }

    pub fn run_stream<Q, GroupPath, ItemPath>(
        self,
        params: Q::Params<'_>,
    ) -> Stream<
        'app,
        'port,
        'd,
        I,
        R,
        results::Row<'port, 'd, Q::Row>,
        ID,
        false,
        true,
        <S::Frame as request::Frame>::Body<Q>,
    >
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        let Self {
            port,
            bound,
            target,
            input,
        } = self;
        let (frame, clock) = input.into_parts(port.deadline);
        Stream::typed::<Q, GroupPath, ItemPath, S::Frame>(port, bound, target, params, frame, clock)
    }

    pub fn command(
        self,
        sql: &str,
    ) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let statement = request::Request::raw(sql);
        task::raw::request::<I, R, api::ExtractUnit<ID>, false, ID>(
            self.port,
            self.bound,
            self.target,
            statement,
            frame,
            clock,
        )
    }

    pub fn copy_in(
        self,
        sql: &str,
        data: &[u8],
    ) -> impl fiber::Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, ID, R, S>
    {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let statement = request::Request::raw_extra(sql, request::Extra::CopyIn { data });
        task::raw::request::<I, R, api::ExtractUnit<ID>, false, ID>(
            self.port,
            self.bound,
            self.target,
            statement,
            frame,
            clock,
        )
    }

    pub fn copy_stream(
        self,
        sql: &str,
    ) -> impl traits::Sink<'d, ID> + use<'app, 'port, 'd, I, ID, R, S> {
        let req = request::Request::raw_extra(sql, request::Extra::CopyInOpen);
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        Stream::<I, R, (), ID, true, false>::new(
            self.port,
            self.bound,
            self.target,
            req,
            frame,
            clock,
        )
    }

    pub fn copy_out(
        self,
        sql: &str,
    ) -> impl traits::Stream<'d, ID, Item = replies::Payload<'port, 'd>>
    + use<'app, 'port, 'd, I, ID, R, S> {
        let (frame, clock) = self.input.into_parts(self.port.deadline);
        let statement = request::Request::raw(sql);
        Stream::<I, R, replies::Payload<'port, 'd>, ID, false, false>::new(
            self.port,
            self.bound,
            self.target,
            statement,
            frame,
            clock,
        )
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, R>
    Client<'app, 'port, 'd, I, ID, R>
where
    R: crate::api::Route<'d, ID>,
{
    pub fn dropped(self) -> u64 {
        self.port.shared.notifications.dropped()
    }

    pub fn next(
        self,
    ) -> impl fiber::Fiber<'d, Output = Result<reply::Notice<'d>, reply::Error<'d, ID>>> {
        results::Next::<'app, 'port, 'd, I, ID> {
            port: self.port,
            waiter: wait::Waiter::new(),
        }
    }

    pub fn listen(
        self,
        channel: crate::Identifier,
    ) -> impl fiber::Fiber<
        'd,
        Output = Result<
            Guard<task::lease::Lease<'app, 'port, 'd, I, R::Pinned, ID>, crate::Identifier>,
            reply::Error<'d, ID>,
        >,
    > {
        let port = self.port;
        let bound = self.bound;
        let target = self.target;
        let statement = request::Quoted::Listen.request(&channel);
        let opening = task::raw::request::<I, R, api::ExtractUnit<ID>, true, ID>(
            port,
            bound,
            target,
            statement,
            (),
            port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let target = target.pin(opening.await?);
            Ok(Guard::named(task::lease::Lease::new(port, bound, target), channel))
        })
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Client<'app, 'port, 'd, I, ID>
{
    pub fn begin(
        self,
    ) -> impl fiber::Fiber<
        'd,
        Output = Result<
            Guard<
                task::lease::Lease<
                    'app,
                    'port,
                    'd,
                    I,
                    crate::port::pool::access::Transaction<'d, ID>,
                    ID,
                >,
            >,
            Error<'d, ID>,
        >,
    > {
        self.transaction().begin()
    }

    pub fn transaction(self) -> api::tx::Builder<'app, 'port, 'd, I, ID> {
        api::tx::Builder {
            port: self.port,
            bound: self.bound,
            isolation: api::tx::Isolation::Default,
            access_mode: api::tx::AccessMode::Default,
            deferral: api::tx::Deferral::Default,
            timeout: None,
        }
    }
}
