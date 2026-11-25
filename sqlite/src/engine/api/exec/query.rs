use crate::api::exec;
use crate::{api, catalogs, row, runtime};
use dope_fiber::abi;
use row::modes::Kind as _;
use std::{ops, result};

pub struct Query<
    'query,
    'connection: 'query,
    'd: 'connection,
    I: catalogs::Catalog = catalogs::Empty,
> {
    start: exec::Start<'query, 'connection, 'd, I>,
    arena: &'query mut runtime::raw::Span,
}

impl<'query, 'connection: 'query, 'd: 'connection, I: catalogs::Catalog>
    Query<'query, 'connection, 'd, I>
{
    pub(crate) const fn new(
        start: exec::Start<'query, 'connection, 'd, I>,
        arena: &'query mut runtime::raw::Span,
    ) -> Self {
        Self { start, arena }
    }
}

impl<'query, 'connection: 'query, 'd: 'connection, I, Q> catalogs::Statement<I, Q>
where
    I: catalogs::HasQuery<Q> + 'query,
    Q: catalogs::TypedQuery,
{
    pub fn execute(
        self,
        source: &'query mut impl api::QuerySource<'connection, 'd, Catalog = I>,
        params: impl api::Bind,
    ) -> impl abi::Fiber<'d, Output = result::Result<(), crate::Error>> {
        exec::Execute::new(source.borrow_query().start, self, params, exec::Command)
    }

    pub fn fetch_one<R: row::raw::Decode + 'query>(
        self,
        source: &'query mut impl api::QuerySource<'connection, 'd, Catalog = I>,
        params: impl api::Bind,
    ) -> impl abi::Fiber<'d, Output = result::Result<R::Borrowed<'query>, crate::Error>> {
        let query = source.borrow_query();
        let init = R::Retention::init(row::modes::Input::new(query.arena));
        let rows = exec::Rows::<R, Q, _>::new(exec::Single::<_, true>(init));
        exec::Execute::new(query.start, self, params, rows)
    }

    pub fn fetch_optional<R: row::raw::Decode + 'query>(
        self,
        source: &'query mut impl api::QuerySource<'connection, 'd, Catalog = I>,
        params: impl api::Bind,
    ) -> impl abi::Fiber<'d, Output = result::Result<Option<R::Borrowed<'query>>, crate::Error>>
    {
        let query = source.borrow_query();
        let init = R::Retention::init(row::modes::Input::new(query.arena));
        let rows = exec::Rows::<R, Q, _>::new(exec::Single::<_, false>(init));
        exec::Execute::new(query.start, self, params, rows)
    }

    pub fn fetch_all<R: row::raw::Decode + 'query>(
        self,
        source: &'query mut impl api::QuerySource<'connection, 'd, Catalog = I>,
        params: impl api::Bind,
    ) -> impl abi::Fiber<'d, Output = result::Result<&'query [R::Borrowed<'query>], crate::Error>>
    {
        let query = source.borrow_query();
        let rows = exec::Rows::<R, Q, _>::new(row::modes::Input::new(query.arena));
        exec::Execute::new(query.start, self, params, rows)
    }

    pub fn stream<R: row::raw::Decode>(
        self,
        source: &'query mut impl api::QuerySource<'connection, 'd, Catalog = I>,
        params: impl api::Bind,
        visit: impl for<'row> FnMut(R::Borrowed<'row>) -> ops::ControlFlow<()>,
    ) -> impl abi::Fiber<'d, Output = result::Result<(), crate::Error>> {
        let rows = exec::Rows::<R, Q, _>::new(visit);
        exec::Execute::new(source.borrow_query().start, self, params, rows)
    }
}
