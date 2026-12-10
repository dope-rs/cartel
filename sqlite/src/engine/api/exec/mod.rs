pub(super) mod active;
pub(in crate::engine) mod raw;
mod sql;
mod tx;

use crate::{api, catalogs, row};
use dope_core::executor::task::Fiber;
use std::marker;

pub(crate) use sql::Sql;
pub(crate) use tx::Tx;

#[doc(hidden)]
pub trait QueryResult {
    type Output;
}
impl<O: raw::Output> QueryResult for O {
    type Output = Result<O::Result, crate::Error>;
}

/// Dense, catalog-branded statement selector.
#[doc(hidden)]
pub struct Statement<I: catalogs::Catalog, const SLOT: usize>(marker::PhantomData<I>);

impl<I: catalogs::Catalog, const SLOT: usize> Statement<I, SLOT> {
    /// Admits this catalog slot at compile time.
    pub const fn of() -> Self {
        const { assert!(SLOT < I::STATEMENTS.len(), "statement") };
        Self(marker::PhantomData)
    }

    pub fn cursor<'s, 'd: 's, R: row::raw::Decode, const N: usize>(
        self,
        source: &'s mut impl api::Source<'d, N, Catalog = I>,
        params: impl api::Query<Self, R>,
    ) -> impl for<'r> crate::sql::Cursor<'r, 'd, Error = crate::Error, Row = R::Borrowed<'r>>
    where
        I: 'd,
    {
        raw::Task::<I, _, _, raw::Borrow<R>, N>::new(source.sql(), self, params, ())
    }

    pub fn run<'call, 'd: 'call, O: raw::Output, const N: usize>(
        self,
        source: &'call impl api::Source<'d, N, Catalog = I>,
        output: O::Input,
        params: impl api::Query<Self, O::Row>,
    ) -> impl Fiber<'d, Output = <O as QueryResult>::Output>
    where
        I: 'd,
    {
        raw::Task::<I, _, _, O, N>::new(source.sql(), self, params, output)
    }
}

/// With `u64`, returns SQLite's change count for the last completed INSERT, UPDATE, or DELETE.
pub struct Command<R = ()>(marker::PhantomData<R>);
pub struct Value<R, const REQUIRED: bool = true>(Option<R>);
pub struct First<'r, R: row::raw::Decode, const REQUIRED: bool = true> {
    arena: Option<row::Arena<'r>>,
    value: Option<R::Borrowed<'r>>,
}
pub struct Collect<'r, R: row::raw::Decode>(row::raw::Retainer<'r, R::Borrowed<'r>>);
pub struct All<R> {
    values: Vec<R>,
    bytes: usize,
}
