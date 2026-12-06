use crate::protocol::value::encode::Element;
use crate::schema::Nullable;

pub trait Sealed {}

impl<T: Nullable> Sealed for T {}
impl<T: Sealed> Sealed for Option<T> {}

impl Sealed for str {}
impl Sealed for [u8] {}
impl Sealed for &str {}
impl<T: Element> Sealed for [T] {}
