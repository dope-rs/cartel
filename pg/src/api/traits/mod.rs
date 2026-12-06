use crate::reply::Error;
use dope::core::executor::task::Fiber;

mod sealed;
pub(crate) use sealed::Sealed;
mod sync;
pub(crate) use sync::Sync;

/// One COPY IN operation; each write borrows its sink and input together.
pub trait Sink<'d, const ID: u8 = 0>: Sealed + Sized {
    fn write<'write>(
        &'write mut self,
        chunk: &'write [u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'write;

    fn cancel(self);
    fn finish(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>>;
}

/// A row or COPY stream. Each item retains its storage beyond the next call.
pub trait Stream<'d, const ID: u8 = 0>: Sealed {
    type Item;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<Self::Item>, Error<'d, ID>>> + '_;
}
