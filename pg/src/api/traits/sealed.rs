use crate::port::ready::targets::Transaction;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::buffer::pool;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for pool::Span {}
impl Sealed for &[u8] {}
impl<const ID: u8> Sealed for conn::Id<'_, KeyTag<ID>> {}
impl<const ID: u8> Sealed for Transaction<'_, ID> {}
