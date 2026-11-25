mod bind;
pub(crate) mod exec;
mod state;
#[doc(hidden)]
pub(crate) mod stmt;
pub(crate) mod tx;
pub(crate) mod work;

use crate::catalogs;
pub(crate) use bind::Bind;
pub use bind::Bound;
pub(crate) use state::{Open, State};

#[doc(hidden)]
pub trait QuerySource<'connection, 'd: 'connection> {
    type Catalog: catalogs::Catalog;

    fn borrow_query(&mut self) -> exec::Query<'_, 'connection, 'd, Self::Catalog>;
}
