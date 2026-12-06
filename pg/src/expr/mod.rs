use crate::{
    Ltree,
    protocol::value::encode::{Element, Param},
    schema::{self, sealed::Sealed},
};
use std::{convert::Infallible, marker::PhantomData};

pub mod builtin;
pub mod input;

pub struct Dialect<T: ?Sized = ()>(Infallible, PhantomData<fn(&T)>);
pub enum TsVector {}
pub enum TsQuery {}

impl Sealed for TsVector {}
impl Sealed for TsQuery {}

pub trait Text: Sealed {}
impl Text for str {}
impl Text for &str {}
impl Text for String {}
impl Text for crate::Text {}

pub trait Document: Sealed {}
impl<T: Text + ?Sized> Document for T {}
impl Document for TsVector {}

pub trait Item: Sealed {
    type Member;
    type Scalar;
}

trait Scalar: builtin::Value {}
impl<T: schema::Scalar + Param> Scalar for T {}
impl Scalar for str {}
impl Scalar for &str {}
impl Scalar for String {}
impl Scalar for [u8] {}
impl Scalar for Vec<u8> {}
impl Scalar for crate::Jsonb {}
impl Scalar for Ltree {}
impl Scalar for TsVector {}
impl Scalar for TsQuery {}
impl Scalar for builtin::Interval {}
impl Scalar for builtin::TimeTz {}

impl<T: Scalar + ?Sized> Item for T {
    type Member = T::Owned;
    type Scalar = T::Owned;
}

impl Item for crate::Text {
    type Member = String;
    type Scalar = String;
}

impl<T: Item> Item for Option<T> {
    type Member = T::Member;
    type Scalar = T::Scalar;
}

impl<T: Item> Item for Vec<T> {
    type Member = Vec<T>;
    type Scalar = T::Scalar;
}

impl<T: Element + Item> Item for [T] {
    type Member = Vec<T::Member>;
    type Scalar = T::Scalar;
}

pub trait Array: Sealed {
    type Item;
}
impl<T: Element + Item> Array for [T] {
    type Item = T::Scalar;
}
impl<T: Item> Array for Vec<T> {
    type Item = T::Scalar;
}

cartel_gen::pg_expressions! {
    trait Dialect {
        fn to_tsvector<T: Text + ?Sized>(self, _: &T) -> TsVector;
        fn to_tsquery<T: Text + ?Sized>(self, _: &T) -> TsQuery;
        fn plainto_tsquery<T: Text + ?Sized>(self, _: &T) -> TsQuery;
        fn phraseto_tsquery<T: Text + ?Sized>(self, _: &T) -> TsQuery;
        fn websearch_to_tsquery<T: Text + ?Sized>(self, _: &T) -> TsQuery;
        fn ts_rank(self, _: &TsVector, _: &TsQuery) -> f32;
        fn fts_match<D: Document + ?Sized>(self, _: &D, _: &TsQuery) -> bool;
        fn pg_contains<L: Array + ?Sized, R: Array<Item = L::Item> + ?Sized>(self, _: &L, _: &R) -> bool;
        fn pg_overlaps<L: Array + ?Sized, R: Array<Item = L::Item> + ?Sized>(self, _: &L, _: &R) -> bool;
        fn array_length<A: Array + ?Sized>(self, _: &A, _: &i32) -> Option<i32>;
        fn cardinality<A: Array + ?Sized>(self, _: &A) -> i32;
        fn like<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn not_like<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn ilike<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn not_ilike<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn regex_match<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn regex_imatch<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn not_regex_match<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn not_regex_imatch<L: Text + ?Sized, R: Text + ?Sized>(self, _: &L, _: &R) -> bool;
        fn is_descendant_of(self, _: &Ltree, _: &Ltree) -> bool;
        fn is_ancestor_of(self, _: &Ltree, _: &Ltree) -> bool;
    }
}
