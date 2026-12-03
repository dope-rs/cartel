use crate::protocol::value::encode::Element;
use crate::schema::{Field, Scalar};

pub trait Sealed {}
pub(crate) trait Nullable {}

impl<T: Nullable> Sealed for T {}
impl<T: Field + Nullable> Sealed for Option<T> {}
impl Sealed for Vec<i32> {}
impl Sealed for Vec<i64> {}
impl Sealed for Vec<String> {}

impl<T: Scalar> Nullable for T {}
impl Nullable for String {}
impl Nullable for crate::Text {}
impl Nullable for crate::Jsonb {}
impl Nullable for crate::Ltree {}
impl Nullable for Vec<u8> {}

impl Sealed for str {}
impl Sealed for [u8] {}
impl Sealed for &str {}
impl<T: Element> Sealed for [T] {}
