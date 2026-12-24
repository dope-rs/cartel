pub trait Sealed {}

impl<W, T> Sealed for &[crate::Command<W, T>] {}
