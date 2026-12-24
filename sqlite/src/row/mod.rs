use crate::value;

pub(crate) mod column;
mod model;
mod part;
pub(crate) mod shape;
mod take;

#[doc(hidden)]
pub use model::Model;
pub use part::Part;
pub(crate) use take::Take;

/// a row as the program reads it, lent or owned
pub trait Read {
    const MODEL: Option<&'static Model> = None;
    type Parts: Part;
    type View<'l>: Copy;
    type Own;
    fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_>;
    fn own(view: Self::View<'_>) -> Result<Self::Own, value::Cause>;
}

cartel_gen::rows!(Sqlite);
