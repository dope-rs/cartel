use crate::{
    Date, Jsonb, Timestamp, TimestampTz,
    expr::{Array, Dialect, Text, TsQuery, TsVector},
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

impl Sealed for Interval {}
impl Sealed for TimeTz {}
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

cartel_gen::pg_expressions! {
    trait Dialect {
        fn lower<T: Text + ?Sized>(self, _: &T) -> String;
        fn upper<T: Text + ?Sized>(self, _: &T) -> String;
        fn trim<T: Text + ?Sized>(self, _: &T) -> String;
        fn char_length<T: Text + ?Sized>(self, _: &T) -> i32;
        fn length<T: Text + ?Sized>(self, _: &T) -> i32;
        fn abs<N: Number>(self, _: &N) -> N;
        fn ceil<N: Number>(self, _: &N) -> f64;
        fn floor<N: Number>(self, _: &N) -> f64;
        fn round<N: Number>(self, _: &N) -> f64;
        fn sqrt<N: Number>(self, _: &N) -> f64;
        fn power<L: Number, R: Number>(self, _: &L, _: &R) -> f64;
        fn concat<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> String;
        fn position<N: Text + ?Sized, H: Text + ?Sized>(self, _: &N, _: &H) -> i32;
        fn coalesce<L: Value + ?Sized, R: Value<Owned = L::Owned> + ?Sized>(
            self, _: &L, _: &R,
        ) -> L::Owned;
        fn substring<T: Text + ?Sized>(self, _: &T, _: &i32, _: &i32) -> String;
        fn replace<T: Text + ?Sized, P: Text + ?Sized, R: Text + ?Sized>(
            self, _: &T, _: &P, _: &R,
        ) -> String;
        fn regexp_replace<T: Text + ?Sized, P: Text + ?Sized, R: Text + ?Sized>(
            self, _: &T, _: &P, _: &R,
        ) -> String;
        fn regexp_match<T: Text + ?Sized, P: Text + ?Sized>(
            self, _: &T, _: &P,
        ) -> Option<Vec<Option<String>>>;
        fn json<K: JsonKey + ?Sized>(self, _: &Jsonb, _: &K) -> Option<Jsonb>;
        fn text<K: JsonKey + ?Sized>(self, _: &Jsonb, _: &K) -> Option<String>;
        fn json_path<P: JsonPath + ?Sized>(self, _: &Jsonb, _: &P) -> Option<Jsonb>;
        fn text_path<P: JsonPath + ?Sized>(self, _: &Jsonb, _: &P) -> Option<String>;
        fn now(self) -> TimestampTz;
        fn current_timestamp(self) -> TimestampTz;
        fn current_date(self) -> Date;
        fn current_time(self) -> TimeTz;
        fn date_part<F: Text + ?Sized, T: DatePart>(self, _: &F, _: &T) -> Option<f64>;
        fn date_trunc<F: Text + ?Sized, T: DateTrunc>(self, _: &F, _: &T) -> T::Output;
        fn age<L: DateTime, R: DateTime>(self, _: &L, _: &R) -> Interval;
    }
}
