use o3::proof::{range, width};

/// a field of an argument, where SQL has a `T`: itself, or the number of a range
#[diagnostic::on_unimplemented(
    message = "a field of `{Self}` stands where the query has `{T}`",
    note = "give the field the type of its column, or a `range::Fitted` of it"
)]
#[doc(hidden)]
pub trait Lends<T> {
    fn lend(self) -> T;
}

impl<T> Lends<T> for T {
    fn lend(self) -> T {
        self
    }
}

impl<W: width::Bitwidth, C: range::Clause> Lends<W> for range::Fitted<W, C> {
    fn lend(self) -> W {
        self.get()
    }
}

impl<W: width::Bitwidth, C: range::Clause> Lends<Option<W>> for Option<range::Fitted<W, C>> {
    fn lend(self) -> Option<W> {
        self.map(range::Fitted::get)
    }
}
