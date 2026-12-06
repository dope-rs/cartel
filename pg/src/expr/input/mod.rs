use crate::{
    expr::{
        TsQuery, TsVector,
        builtin::{Interval, TimeTz},
    },
    protocol::value::encode::Element,
    schema::{Nullable, sealed::Sealed},
};

mod presence;
pub use presence::Presence;

pub trait Input: Sealed {
    type Base: ?Sized;
    type Null: Presence;
}

trait Plain: Sealed {}
impl<T: Nullable> Plain for T {}
impl Plain for str {}
impl Plain for &str {}
impl Plain for [u8] {}
impl<T: Element> Plain for [T] {}
impl Plain for TsVector {}
impl Plain for TsQuery {}
impl Plain for Interval {}
impl Plain for TimeTz {}

impl<T: Plain + ?Sized> Input for T {
    type Base = T;
    type Null = ();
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
