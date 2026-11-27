//! PostgreSQL client capabilities issued by an actual protocol session.
//!
//! A driver-owned port cannot mint a client directly:
//!

use dope::core::driver::route::KeyTag;

use crate::port::pool::access;
use crate::reply;
use dope::manifold::client::conn;
use std::marker;

#[derive(Clone, Copy)]
pub struct Pooled;

/// Exact owner-bound destination of one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Target<'d, const ID: u8> {
    conn: conn::Id<'d, KeyTag<ID>>,
    generation: Option<access::Generation>,
}

impl<'d, const ID: u8> Target<'d, ID> {
    pub(crate) const fn new(conn: conn::Id<'d, KeyTag<ID>>) -> Self {
        Self {
            conn,
            generation: None,
        }
    }
}

impl<'d, const ID: u8> From<access::Transaction<'d, ID>> for Target<'d, ID> {
    fn from(tx: access::Transaction<'d, ID>) -> Self {
        Self {
            conn: tx.conn,
            generation: Some(tx.generation),
        }
    }
}

mod client;
pub mod ops;
pub(super) mod request;
pub mod results;
pub mod sql;
pub(crate) mod task;
pub mod traits;
pub mod tx;

#[doc(hidden)]
pub use crate::port::pool::slot::Route;
#[doc(hidden)]
pub use client::Context;
pub use ops::Query as Client;
#[doc(hidden)]
pub use request::{Acquired, Input};

impl traits::sealed::Sealed for Pooled {}
impl traits::sealed::Sealed for () {}
impl traits::sealed::Sealed for Acquired<'_> {}
impl<'d, const ID: u8> traits::sealed::Sealed for conn::Id<'d, KeyTag<ID>> {}
impl<'d, const ID: u8> traits::sealed::Sealed for access::Transaction<'d, ID> {}

fn check_open<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: crate::port::Instance, const ID: u8>(
    client: Context<'app, 'port, 'd, B, I, ID>,
) -> Result<(), reply::Error<'d, ID>> {
    client.port.shared.failure().map_or(Ok(()), Err)
}

pub(super) struct ExtractAll<T, const ID: u8 = 0>(marker::PhantomData<fn() -> T>);
struct ExtractUnit<const ID: u8 = 0, const REQUIRED: bool = false>;
pub(super) struct ExtractFirst<T>(marker::PhantomData<fn() -> T>);

pub(crate) trait Sync {
    const BOUNDARY: crate::port::requests::Boundary = crate::port::requests::Boundary::Close;
    const ACCEPTED: cartel_core::reply::recv::Accepted;
}
impl<T, const ID: u8> Sync for ExtractAll<T, ID> {
    const ACCEPTED: cartel_core::reply::recv::Accepted =
        cartel_core::reply::recv::Accepted::Complete;
}
impl<const ID: u8, const REQUIRED: bool> Sync for ExtractUnit<ID, REQUIRED> {
    const BOUNDARY: crate::port::requests::Boundary = if REQUIRED {
        crate::port::requests::Boundary::Required
    } else {
        crate::port::requests::Boundary::Close
    };
    const ACCEPTED: cartel_core::reply::recv::Accepted = cartel_core::reply::recv::Accepted::Unit;
}
impl<T, const ID: u8> Sync for ExtractFirst<Result<T, reply::Error<'_, ID>>> {
    const ACCEPTED: cartel_core::reply::recv::Accepted = cartel_core::reply::recv::Accepted::First;
}
