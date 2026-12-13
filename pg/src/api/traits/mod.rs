use crate::reply::Error;
use dope_fiber::task::Fiber;

mod sealed;
pub(crate) use sealed::Sealed;
mod sync;
pub use sync::Sync;

/// A row stream. Each item can outlive the next call.
pub trait Stream<'d, const ID: u8 = 0>: Sealed {
    type Item;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<Self::Item>, Error<'d, ID>>> + '_;
}
