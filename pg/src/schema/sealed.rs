use crate::expr::{Dialect, input::Plain};

pub trait Sealed {}
impl<T: ?Sized> Sealed for T where Dialect<T>: Plain {}
impl<T: Sealed> Sealed for Option<T> {}
impl<T: Sealed + ?Sized> Sealed for &T {}
