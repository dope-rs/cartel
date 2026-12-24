use crate::{sql, value};
use o3::data::bytes::json;
use std::marker;

pub struct Dialect<T: ?Sized>(marker::PhantomData<T>);

pub enum Arith {}
pub enum Whole {}
pub enum Real {}
pub enum Sum {}
pub enum Mean {}
pub enum Extrema {}
pub enum Text {}
pub enum Items {}
pub enum Search {}
pub enum Key {}
pub enum Path {}
pub enum Part {}
pub enum Trunc {}
pub enum Age {}
pub enum Plain {}

pub enum Clock {}
pub enum Interval {}
pub enum Query {}
pub enum Vector {}

pub struct Index<K: ?Sized>(marker::PhantomData<K>);

cartel_gen::builtin!(Postgres);

cartel_gen::each! {
    [str, &str, String]
    impl sql::Takes<Text> for Each { type Gives = String; }
    impl sql::Takes<Plain> for Each { type Gives = String; }
    impl sql::Takes<Extrema> for Each { type Gives = String; }
    impl sql::Takes<Search> for Each { type Gives = bool; }
    impl sql::Takes<Key> for Each { type Gives = Option<json::Raw<String>>; }
}

cartel_gen::each! {
    [i16, i32, i64]
    impl sql::Takes<Whole> for Each { type Gives = Self; }
}

cartel_gen::each! {
    [i16, i32, i64, f32, f64]
    impl sql::Takes<Arith> for Each { type Gives = Self; }
    impl sql::Takes<Plain> for Each { type Gives = Self; }
    impl sql::Takes<Extrema> for Each { type Gives = Self; }
    impl sql::Takes<Real> for Each { type Gives = f64; }
}

cartel_gen::each! {
    [i16, i32]
    impl sql::Takes<Sum> for Each { type Gives = i64; }
}

cartel_gen::each! {
    [f32, f64]
    impl sql::Takes<Sum> for Each { type Gives = Self; }
    impl sql::Takes<Mean> for Each { type Gives = f64; }
}

cartel_gen::each! {
    [bool, Vec<u8>, json::Strings<Vec<u8>>, crate::Uuid, crate::Date, crate::Time,
     crate::Timestamp, crate::Timestamptz, Clock, Interval, Query, Vector]
    impl sql::Takes<Plain> for Each { type Gives = Self; }
}

cartel_gen::each! {
    [crate::Date, crate::Time, crate::Timestamp, crate::Timestamptz, Clock, Interval]
    impl sql::Takes<Extrema> for Each { type Gives = Self; }
    impl sql::Takes<Part> for Each { type Gives = f64; }
}

cartel_gen::each! {
    [crate::Date, crate::Timestamp, crate::Timestamptz]
    impl sql::Takes<Age> for Each { type Gives = Interval; }
}

cartel_gen::each! {
    [crate::Timestamp, crate::Timestamptz, Interval]
    impl sql::Takes<Interval> for Each { type Gives = Self; }
    impl sql::Takes<Trunc> for Each { type Gives = Self; }
}

cartel_gen::each! {
    [Clock, Interval, Query, Vector]
    impl sql::Input for Each { type Base = Self; type Null = sql::Required; }
}

cartel_gen::each! {
    [[T], Vec<T>]
    impl<T: sql::Takes<Text>> sql::Takes<Path> for Each {
        type Gives = Option<json::Raw<String>>;
    }
    impl<T: value::Param<Base: sql::Takes<Plain>>> sql::Takes<Items> for Each {
        type Gives = <T::Base as sql::Takes<Plain>>::Gives;
    }
    impl<T: value::Param<Base: sql::Takes<Plain>>> sql::Takes<Plain> for Each {
        type Gives = Vec<<T::Null as sql::Presence>::Wrap<<Self as sql::Takes<Items>>::Gives>>;
    }
    impl<T: value::Param<Base: sql::Takes<Plain>>> sql::Takes<Extrema> for Each {
        type Gives = <Self as sql::Takes<Plain>>::Gives;
    }
    impl<K: sql::Takes<Whole>, T: value::Param<Base: sql::Takes<Plain>>>
        sql::Takes<Index<K>> for Each
    {
        type Gives = <Self as sql::Takes<Items>>::Gives;
    }
}

impl<K: sql::Takes<Key> + ?Sized> sql::Takes<Index<K>> for json::Raw<String> {
    type Gives = json::Raw<String>;
}

impl sql::Takes<Interval> for crate::Time {
    type Gives = Self;
}

impl sql::Takes<Interval> for crate::Date {
    type Gives = crate::Timestamp;
}

impl sql::Takes<Trunc> for crate::Date {
    type Gives = crate::Timestamptz;
}

impl sql::Takes<Trunc> for crate::Time {
    type Gives = Interval;
}

impl sql::Takes<Search> for Vector {
    type Gives = bool;
}

impl sql::Takes<Key> for i32 {
    type Gives = Option<json::Raw<String>>;
}

impl sql::Takes<Plain> for [u8] {
    type Gives = Vec<u8>;
}

impl<T> sql::Takes<Plain> for crate::Range<T> {
    type Gives = Self;
}

impl sql::Takes<Plain> for json::Raw<String> {
    type Gives = json::Raw<String>;
}
