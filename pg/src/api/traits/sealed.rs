use crate::port::{ready::targets::Transaction, requests::Buffer};
use dope::{
    core::driver::route::KeyTag,
    manifold::{client::conn, network::conn::egress::NonEmpty},
};
use o3::buffer::pool::Span;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for str {}
impl Sealed for String {}
impl Sealed for crate::Identifier {}
impl<T: crate::Name + ?Sized> Sealed for &T {}
impl<I> Sealed for Buffer<I> {}
impl Sealed for &[u8] {}
impl Sealed for NonEmpty<Span> {}
impl<const ID: u8> Sealed for conn::Id<'_, KeyTag<ID>> {}
impl<const ID: u8> Sealed for Transaction<'_, ID> {}
