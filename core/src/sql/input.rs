use crate::sql;
use o3::{data::bytes::json, proof::range};

/// a type that an expression of SQL takes
pub trait Input {
    type Base: ?Sized;
    type Null: sql::Presence;
}

cartel_gen::each! {
    [i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, bool, f32, f64, str, String]
    impl Input for Each {
        type Base = Self;
        type Null = sql::Required;
    }
}

impl<T: Input + ?Sized> Input for &T {
    type Base = T::Base;
    type Null = T::Null;
}

impl<T: Input> Input for Option<T> {
    type Base = T::Base;
    type Null = sql::Optional;
}

impl<T: Input> Input for [T] {
    type Base = Self;
    type Null = sql::Required;
}

impl<T: Input> Input for Vec<T> {
    type Base = Self;
    type Null = sql::Required;
}

cartel_gen::each! {
    [i8, i16, i32, i64, isize, u8, u16, u64, usize]
    impl<C> Input for range::Fitted<Each, C> {
        type Base = Each;
        type Null = sql::Required;
    }
}

/// PostgreSQL has no `u32`, the next that holds it all is `bigint`
impl<C> Input for range::Fitted<u32, C> {
    type Base = i64;
    type Null = sql::Required;
}

impl<T> Input for json::Raw<T> {
    type Base = json::Raw<String>;
    type Null = sql::Required;
}

impl<T> Input for json::Strings<T> {
    type Base = json::Strings<Vec<u8>>;
    type Null = sql::Required;
}
