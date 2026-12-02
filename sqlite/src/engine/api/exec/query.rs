use crate::{api, catalogs, row};
use api::{Direct, exec};
use dope_core::executor::task::Fiber;

impl<'call, 'd: 'call, I: catalogs::Catalog + 'd, const SLOT: usize> catalogs::Statement<I, SLOT> {
    pub fn request<'params, Q, O, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        params: Q::Params<'params>,
        output: O::Input,
    ) -> impl Fiber<'d, Output = Result<O::Result, crate::Error>>
    where
        Q: api::Query<I, SLOT>,
        O: exec::Output<Row = Q::Row>,
    {
        exec::Task::<I, Q, _, O, SLOT, N>::new(source.native(), self, params, output)
    }

    pub fn execute<const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<(), crate::Error>> {
        self.request::<Direct<_, ()>, exec::Command, N>(source, params, ())
    }

    pub fn value<R, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<R, crate::Error>>
    where
        R: Copy + for<'row> row::raw::Decode<Borrowed<'row> = R>,
    {
        self.request::<Direct<_, R>, exec::Value<R, true>, N>(source, params, ())
    }

    pub fn optional_value<R, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<Option<R>, crate::Error>>
    where
        R: Copy + for<'row> row::raw::Decode<Borrowed<'row> = R>,
    {
        self.request::<Direct<_, R>, exec::Value<R, false>, N>(source, params, ())
    }

    pub fn first<'rows, R: row::raw::Decode, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        arena: row::Arena<'rows>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<R::Borrowed<'rows>, crate::Error>> {
        self.request::<Direct<_, R>, exec::First<'rows, R, true>, N>(source, params, arena)
    }

    pub fn optional_first<'rows, R: row::raw::Decode, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        arena: row::Arena<'rows>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<Option<R::Borrowed<'rows>>, crate::Error>> {
        self.request::<Direct<_, R>, exec::First<'rows, R, false>, N>(source, params, arena)
    }

    pub fn collect<'rows, R: row::raw::Decode, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        arena: row::Arena<'rows>,
        params: impl api::Bind,
    ) -> impl Fiber<'d, Output = Result<&'rows [R::Borrowed<'rows>], crate::Error>>
    where
        R::Borrowed<'rows>: 'rows,
    {
        self.request::<Direct<_, R>, exec::Collect<'rows, R>, N>(source, params, arena)
    }
}
