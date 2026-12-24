use crate::sql;
use std::marker;

pub struct Dialect<T: ?Sized>(marker::PhantomData<T>);

pub enum Arith {}
pub enum Whole {}
pub enum Sum {}
pub enum Mean {}
pub enum Extrema {}
pub enum Text {}
pub enum Plain {}

cartel_gen::builtin!(Sqlite);

cartel_gen::each! {
    [str, &str, String]
    impl sql::Takes<Text> for Each { type Gives = String; }
    impl sql::Takes<Plain> for Each { type Gives = String; }
    impl sql::Takes<Extrema> for Each { type Gives = String; }
}

cartel_gen::each! {
    [i32, i64]
    impl sql::Takes<Whole> for Each { type Gives = Self; }
    impl sql::Takes<Sum> for Each { type Gives = i64; }
}

cartel_gen::each! {
    [i32, i64, f64]
    impl sql::Takes<Arith> for Each { type Gives = Self; }
    impl sql::Takes<Mean> for Each { type Gives = f64; }
}

cartel_gen::each! {
    [bool, i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64, Vec<u8>]
    impl sql::Takes<Plain> for Each { type Gives = Self; }
    impl sql::Takes<Extrema> for Each { type Gives = Self; }
}

cartel_gen::each! {
    [[u8]]
    impl sql::Takes<Plain> for Each { type Gives = Vec<u8>; }
    impl sql::Takes<Extrema> for Each { type Gives = Vec<u8>; }
}

impl sql::Takes<Sum> for f64 {
    type Gives = Self;
}
