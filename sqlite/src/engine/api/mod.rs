mod bind;
pub(crate) mod exec;
mod state;
pub(crate) mod stmt;
pub(crate) mod work;

use crate::{catalogs, conn};
pub(crate) use bind::Direct;
pub use bind::{Bind, Static};
pub(crate) use state::Open;

#[doc(hidden)]
pub trait Query<I: catalogs::Catalog, const SLOT: usize> {
    type Params<'p>;
    type Row;

    fn bind<'bind, 'p>(
        params: &'bind Self::Params<'p>,
    ) -> impl Bind + use<'bind, 'p, Self, I, SLOT>;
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
