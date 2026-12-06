//! Redis client capabilities issued by an exact protocol session.
//!
//! Driver storage cannot mint a client before attachment:
//!

use std::{convert::Infallible, mem, num::NonZero};

use dope::core::{client, driver::route::KeyTag, executor::task::Fiber};
use dope::manifold::client::conn::Id;
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};

use crate::protocol::parser::frame::rows;
use crate::request::batch::{self, Program};
use crate::{
    api,
    port::command::{
        Command,
        sessions::{Change, Conditional, Token},
    },
    request::{self, encode},
    value::reply,
};
use conn::acquire;
use conn::tx;
use ops::scripts::{self, Frame as _};

pub mod conn;
pub mod connect;
mod failure;
mod node;
pub mod nonempty;
pub mod ops;
pub mod plan;
pub mod settings;

pub(crate) use failure::{Failure, Recorded};
pub use node::Node;

pub(super) const CONNECTOR_CONNECTION_LIMIT: usize = u32::MAX as usize;

type Response<'app, 's, 'd, T, R, const ID: u8, L = Infallible, K = Id<'d, KeyTag<ID>>> =
    Command<'app, 's, 'd, T, Result<R, crate::ReplyFailure<'app, 'd, ID>>, ID, L, K>;

type RawTarget<T> = Change<T, false, Conditional<true>>;
type RawResponse<'app, 's, 'd, T, R, const ID: u8> =
    Response<'app, 's, 'd, RawTarget<T>, R, ID, Infallible, Token<'app, 's, 'd, ID>>;
type Outcome<'s, 'app, 'd, S, F, const ID: u8> = Result<
    Option<rows::Executed<'s, 'app, 'd, S, F>>,
    tx::Error<crate::ReplyFailure<'app, 'd, ID>>,
>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct GeoUnit<'a>(&'a [u8]);

impl<'a> GeoUnit<'a> {
    pub const METERS: Self = Self(b"m");
    pub const KILOMETERS: Self = Self(b"km");
    pub const MILES: Self = Self(b"mi");
    pub const FEET: Self = Self(b"ft");

    pub const fn from_bytes(value: &'a [u8]) -> Self {
        Self(value)
    }
}

impl AsRef<[u8]> for GeoUnit<'_> {
    fn as_ref(&self) -> &[u8] {
        self.0
    }
}

const _: () = assert!(size_of::<Option<GeoUnit<'_>>>() == size_of::<&[u8]>());

#[derive(Clone, Copy, PartialEq)]
pub struct GeoCoord {
    pub longitude: f64,
    pub latitude: f64,
}

impl GeoCoord {
    pub fn new(lon: f64, lat: f64) -> Self {
        Self {
            longitude: lon,
            latitude: lat,
        }
    }
}

#[repr(transparent)]
pub struct Redis<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0> {
    pub(super) port: client::Bound<'app, 'd, B, &'app crate::Port<'s, 'd, ID>>,
}

impl<B: ?Sized, const ID: u8> Copy for Redis<'_, '_, '_, B, ID> {}

impl<B: ?Sized, const ID: u8> Clone for Redis<'_, '_, '_, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'s, 'd, B: ?Sized, const ID: u8> AsRef<crate::Port<'s, 'd, ID>> for Redis<'_, 's, 'd, B, ID> {
    fn as_ref(&self) -> &crate::Port<'s, 'd, ID> {
        &self.port
    }
}

impl<B: ?Sized, const ID: u8> Return for Redis<'_, '_, '_, B, ID> {
    type Item = pool::Span;

    fn return_item(self, frame: Self::Item) {
        self.port.discard(frame);
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> {
    pub fn cmd<R>(self, args: &[&[u8]]) -> RawResponse<'app, 's, 'd, Self, R, ID> {
        self.slices::<R, false, _>(&[], args)
    }

    pub fn slices<'a, R, const SECRET: bool, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> RawResponse<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => {
                return Command::rejected(Conditional::<true>::change(self, false), error);
            }
        };
        let tail = tail.as_ref();
        let target =
            Conditional::<true>::change(self, !ops::reusable(prefix.iter().chain(tail).copied()));
        Command::new(
            target,
            out.slices::<SECRET, N>(prefix, tail),
            self.port.deadline,
        )
    }

    pub fn sequence<R, const N: usize, const W: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: impl Iterator<Item = [impl AsRef<[u8]>; W]> + Clone,
    ) -> RawResponse<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => {
                return Command::rejected(Conditional::<true>::change(self, false), error);
            }
        };
        Command::new(
            Conditional::<true>::change(self, !ops::reusable(prefix.iter().copied())),
            out.sequence(prefix, declared, items),
            self.port.deadline,
        )
    }

    pub fn eval<R>(self, call: &impl scripts::Invocation) -> Response<'app, 's, 'd, Self, R, ID> {
        scripts::Prepared::issue(call, self, self.as_ref(), self.port.deadline)
    }

    pub fn eval_sized<O>(
        self,
        call: scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
    ) -> Command<'app, 's, 'd, Self, O, ID> {
        let out = match self.as_ref().sized(call.length) {
            Ok(out) => out,
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, call.write(out), self.port.deadline)
    }

    pub fn acquire(
        self,
    ) -> impl Fiber<'d, Output = Result<api::Acquired<'d, Lease<Self, lease::Open>>, crate::Error<'d, ID>>>
    {
        acquire::Frame::new(self, &self.port.requests.direct)
    }

    pub fn try_bulk(
        self,
        required: NonZero<usize>,
    ) -> Result<
        impl Fiber<
            'd,
            Output = Result<api::Acquired<'d, Lease<Self, lease::Open>>, crate::Error<'d, ID>>,
        >,
        request::Error,
    > {
        Ok(acquire::Frame::new(
            self,
            self.port.requests.bulk(required)?,
        ))
    }

    pub fn connection(
        self,
    ) -> impl Fiber<'d, Output = Result<conn::Connection<'app, 's, 'd, B, ID>, crate::Error<'d, ID>>>
    {
        acquire::Acquire::new(self)
    }

    pub fn encode<O, const DIRECT: usize>(
        self,
        prepared: Result<
            scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
            request::Error,
        >,
    ) -> impl Fiber<
        'd,
        Output = Result<
            Command<'app, 's, 'd, Self, O, ID>,
            reply::Failure<crate::Error<'d, ID>, crate::Bytes<'app, 'd>>,
        >,
    > {
        dope_fiber::fiber!('d => async move {
            let prepared = prepared.map_err(crate::Error::Request)?;
            if prepared.wire_len().get() <= DIRECT {
                return Ok(self.eval_sized(prepared));
            }
            let bound = self
                .port
                .requests
                .bind_bulk(prepared.wire_len())
                .map_err(crate::Error::Request)?;
            let api::Acquired { frame, deadline } = acquire::Frame::new(self, bound).await?;
            Ok(Command::new(self, prepared.write(frame), deadline))
        })
    }

    /// Waits until this client's pool has an active Redis connection.
    pub fn wait_active(self) -> impl Fiber<'d, Output = Result<(), crate::Error<'d, ID>>> {
        acquire::Ready::new(self)
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Redis<'_, '_, '_, ()>>() == word);
    assert!(mem::align_of::<Redis<'_, '_, '_, ()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Redis<'_, '_, '_, ()>>>() == word);
    assert!(!mem::needs_drop::<Redis<'_, '_, '_, ()>>());
};

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> {
    pub fn transaction<const N: usize, P: Program, F: rows::Rows<P::Shape>>(
        self,
        program: batch::Plan<P, F, N>,
    ) -> impl Fiber<'d, Output = Outcome<'s, 'app, 'd, P::Shape, F, ID>> {
        dope_fiber::fiber!('d => async move {
            let conn = self.connection().await.map_err(|cause| tx::Error::Begin(cause.into()))?;
            conn.transaction(program).await
        })
    }
}
