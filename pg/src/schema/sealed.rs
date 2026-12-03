use crate::protocol::value::encode::Element;
use crate::schema::{Field, Nullable};

pub trait Sealed {}

impl<T: Nullable> Sealed for T {}
impl<T: Field + Nullable> Sealed for Option<T> {}
impl Sealed for Vec<i32> {}
impl Sealed for Vec<i64> {}
impl Sealed for Vec<String> {}

impl Sealed for str {}
impl Sealed for [u8] {}
impl Sealed for &str {}
impl<T: Element> Sealed for [T] {}
