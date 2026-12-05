mod bind;
pub(crate) mod exec;
mod state;
pub(crate) mod stmt;
pub(crate) mod work;

use crate::{catalogs, conn};
pub use bind::{Bind, Static};
pub(crate) use state::Open;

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

impl<I: catalogs::Catalog, const N: usize> Sealed for conn::Native<'_, '_, I, N> {}
impl<I: catalogs::Catalog> Sealed for conn::Transaction<'_, '_, I> {}

/// Exclusive native execution authority.
pub trait Source<'d, const N: usize>: Sealed {
    type Catalog: catalogs::Catalog;

    #[doc(hidden)]
    fn native<'call>(&'call mut self) -> conn::Native<'call, 'd, Self::Catalog, N>
    where
        'd: 'call;
}
