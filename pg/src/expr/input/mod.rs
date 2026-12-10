use crate::{
    Binary,
    expr::{Dialect, Item},
    protocol::value::encode::Element,
    schema::sealed::Sealed,
};

mod presence;
pub use presence::Presence;

pub trait Input: Sealed {
    type Base: ?Sized;
    type Null: Presence;
}

pub(crate) trait Plain {}
impl Plain for Dialect<str> {}
impl Plain for Dialect<[u8]> {}
impl Plain for Dialect<String> {}
impl Plain for Dialect<Vec<u8>> {}
impl<T: Item> Plain for Dialect<Vec<T>> {}
impl<T: Element> Plain for Dialect<[T]> {}
impl<const OID: u32, B> Plain for Dialect<Binary<OID, B>> {}

impl<T: ?Sized> Input for T
where
    Dialect<T>: Plain,
{
    type Base = T;
    type Null = ();
}

impl<T: Input + ?Sized> Input for &T {
    type Base = T::Base;
    type Null = T::Null;
}

impl<T: Input> Input for Option<T> {
    type Base = T::Base;
    type Null = Self;
}

pub trait Sum: Sealed {
    type Output;
}
impl Sum for i16 {
    type Output = i64;
}
impl Sum for i32 {
    type Output = i64;
}
impl Sum for f32 {
    type Output = Self;
}
impl Sum for f64 {
    type Output = Self;
}

pub trait Mean: Sealed {}
impl Mean for f32 {}
impl Mean for f64 {}
