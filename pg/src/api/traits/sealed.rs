use crate::port::access;
use dope::core::driver::route::KeyTag;
use dope::manifold::client::conn;
use o3::buffer::pool;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for pool::Span {}
impl Sealed for &[u8] {}
impl<'d, const ID: u8> Sealed for conn::Id<'d, KeyTag<ID>> {}
impl<'d, const ID: u8> Sealed for access::Transaction<'d, ID> {}
