use crate::value;
use o3::data::bytes::write;

mod cell;
mod ear;
mod fields;
mod leaf;
mod part;
mod unread;

pub(crate) use cell::Cell;
pub(crate) use ear::Ear;
#[doc(hidden)]
pub use fields::Fields;
#[doc(hidden)]
pub use leaf::Leaf;
pub use part::Part;
#[doc(hidden)]
pub use unread::Unread;

pub trait Read {
    type Parts: Part;
    type Lent: Part<write::Jury>;
    type View<'l>: Copy;
    type Own;
    fn view(parts: <Self::Parts as Part>::View<'_>) -> Self::View<'_>;
    fn own(view: Self::View<'_>) -> Result<Self::Own, value::Cause>;
}

cartel_gen::rows!(Postgres);
