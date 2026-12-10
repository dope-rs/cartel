use crate::{
    Date, Jsonb, Ltree, Timestamp, TimestampTz,
    expr::{Array, Dialect, Document, Text, TsQuery, TsVector, input::Plain},
    protocol::value::encode::Element,
    schema::{Field, array::Kind, sealed::Sealed},
};

pub trait Number: Sealed {}
pub trait Integer: Number {}

impl Number for i16 {}
impl Number for i32 {}
impl Number for i64 {}
impl Number for f32 {}
impl Number for f64 {}
impl Integer for i16 {}
impl Integer for i32 {}
impl Integer for i64 {}

pub enum Interval {}
pub enum TimeTz {}

pub trait DatePart: Sealed {}
pub trait DateTrunc: DatePart {
    type Output;
}
pub trait DateTime: DateTrunc {}

impl Plain for Dialect<Interval> {}
impl Plain for Dialect<TimeTz> {}
impl DatePart for Date {}
impl DatePart for Timestamp {}
impl DatePart for TimestampTz {}
impl DatePart for Interval {}
impl DatePart for TimeTz {}
impl DateTrunc for Date {
    type Output = TimestampTz;
}
impl DateTrunc for Timestamp {
    type Output = Timestamp;
}
impl DateTrunc for TimestampTz {
    type Output = TimestampTz;
}
impl DateTrunc for Interval {
    type Output = Interval;
}
impl DateTime for Date {}
impl DateTime for Timestamp {}
impl DateTime for TimestampTz {}

pub trait Value: Sealed {
    type Owned;
}

impl<T: Field> Value for T {
    type Owned = T;
}
impl Value for str {
    type Owned = String;
}
impl Value for &str {
    type Owned = String;
}
impl Value for [u8] {
    type Owned = Vec<u8>;
}
impl<T: Element + Value> Value for [T] {
    type Owned = Vec<T::Owned>;
}
impl Value for Interval {
    type Owned = Self;
}
impl Value for TimeTz {
    type Owned = Self;
}
impl Value for TsQuery {
    type Owned = Self;
}
impl Value for TsVector {
    type Owned = Self;
}

pub trait MinMax: Value {}
impl<T: Number + Value> MinMax for T {}
impl MinMax for Date {}
impl MinMax for Timestamp {}
impl MinMax for TimestampTz {}
impl MinMax for TimeTz {}
impl MinMax for Interval {}
impl MinMax for str {}
impl MinMax for &str {}
impl MinMax for String {}
impl MinMax for crate::Text {}
impl<T: Element + Value> MinMax for [T] {}
impl<T: Kind> MinMax for Vec<T> {}

pub trait JsonKey: Sealed {}
impl<T: Text + ?Sized> JsonKey for T {}
impl JsonKey for i32 {}

pub trait JsonPath: Array {}
impl JsonPath for [&str] {}
impl JsonPath for Vec<String> {}
impl JsonPath for Vec<Option<String>> {}

cartel_gen::pg_expressions!(Dialect);
