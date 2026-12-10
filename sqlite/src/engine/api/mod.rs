mod bind;
pub(crate) mod exec;
pub(crate) mod stmt;
pub(crate) mod work;

use crate::{catalogs, conn};
pub use bind::{Bind, Static, ToSql};

#[doc(hidden)]
pub trait Query<C, R> {
    fn bindings(&self) -> impl Bind;
}

impl<C, R, P: Bind> Query<C, R> for P {
    fn bindings(&self) -> impl Bind {
        self
    }
}

pub trait Sealed {}

impl<I: catalogs::Catalog> Sealed for crate::Connection<'_, '_, '_, I> {}
impl<I: catalogs::Catalog> Sealed for conn::Native<'_, '_, I> {}
impl<I: catalogs::Catalog> Sealed for conn::Transaction<'_, '_, I> {}
impl<I: catalogs::Catalog> Sealed for conn::Savepoint<'_, '_, I> {}

/// Access to an installed connection or its current transaction.
pub trait Source<'d, const N: usize>: Sealed {
    type Catalog: catalogs::Catalog + 'd;

    #[doc(hidden)]
    fn sql(&self) -> exec::Sql<'_, 'd, Self::Catalog, N>;
}
