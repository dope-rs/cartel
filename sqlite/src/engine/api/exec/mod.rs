mod active;
pub(in crate::engine) mod raw;
mod tx;

use crate::{api, catalogs, row};
use dope_core::executor::task::Fiber;
use std::{marker, mem};

pub(crate) use tx::Tx;

/// Dense, catalog-branded statement selector.
#[doc(hidden)]
pub struct Statement<I: catalogs::Catalog, const SLOT: usize>(marker::PhantomData<I>);

impl<I: catalogs::Catalog, const SLOT: usize> Statement<I, SLOT> {
    /// Admits this catalog slot at compile time.
    pub const fn of() -> Self {
        const { assert!(SLOT < I::STATEMENTS.len(), "statement") };
        Self(marker::PhantomData)
    }

    pub fn run<'call, 'd: 'call, O: raw::Output, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        output: O::Input,
        params: impl api::Query<Self, O::Row>,
    ) -> impl Fiber<'d, Output = Result<O::Result, crate::Error>>
    where
        I: 'd,
    {
        raw::Task::<I, _, _, O, N>::new(source.native(), self, params, output)
    }
}

pub struct Command;

pub struct Value<R, const REQUIRED: bool = true> {
    first: Option<R>,
    rows: usize,
}

enum One<'rows, T: Copy> {
    Unread(row::Arena<'rows>),
    Value(T),
}

pub struct First<'rows, R: row::raw::Decode, const REQUIRED: bool = true> {
    first: mem::MaybeUninit<One<'rows, R::Borrowed<'rows>>>,
    rows: usize,
}

pub struct Collect<'rows, R: row::raw::Decode> {
    retained: row::raw::Retainer<'rows, R::Borrowed<'rows>>,
    rows: usize,
}
