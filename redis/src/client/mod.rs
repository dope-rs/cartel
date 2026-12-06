//! Redis client capabilities issued by an exact protocol session.
//!
//! Driver storage cannot mint a client before attachment:
//!

use std::{mem, num::NonZero};

use dope::{
    core::{client, executor::task::Fiber},
    manifold::{app::env, service},
    net,
};
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};

use crate::{
    api,
    port::command::Command,
    request::{self, encode},
    value::{self, reply},
};
use conn::acquire;
use ops::scripts;

pub mod conn;
pub mod connect;
mod failure;
mod node;
pub mod nonempty;
pub mod ops;
pub mod plan;
pub mod settings;

pub(crate) use failure::Failure;
pub use node::Node;

pub(super) const CONNECTOR_CONNECTION_LIMIT: usize = u32::MAX as usize;

pub(crate) type Snapshot<E> = service::Snapshot<
    service::Endpoint<
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
    >,
>;

type Response<'app, 's, 'd, T, R, const ID: u8> = Command<
    'app,
    's,
    'd,
    T,
    Result<R, reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>>,
    ID,
>;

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

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> AsRef<crate::Port<'s, 'd, ID>>
    for Redis<'app, 's, 'd, B, ID>
{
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
    pub fn command<R, const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.command(args), self.port.deadline)
    }

    pub fn slices<'a, R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.slices(prefix, tail), self.port.deadline)
    }

    pub fn secret<'a, R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.secret(prefix, tail), self.port.deadline)
    }

    pub fn sequence<R, const N: usize, const W: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: impl Iterator<Item = [impl AsRef<[u8]>; W]> + Clone,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.sequence(prefix, declared, items),
            self.port.deadline,
        )
    }

    pub fn range<R, const N: usize>(
        self,
        verb: &[u8],
        suffix: &[&[u8]; N],
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.range(verb, suffix, key, start, stop),
            self.port.deadline,
        )
    }

    pub fn scan<R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<NonZero<u64>>,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.scan(prefix, cursor, pattern, count),
            self.port.deadline,
        )
    }

    pub fn float<R, const EXISTS: bool>(
        self,
        verb: &[u8],
        key: &[u8],
        value: f64,
        member: &[u8],
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.float::<EXISTS>(verb, key, value, member),
            self.port.deadline,
        )
    }

    pub fn set_ttl<R>(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: NonZero<u64>,
    ) -> Response<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.set_ttl(key, value, unit, ttl.get()),
            self.port.deadline,
        )
    }

    pub fn eval<R>(self, call: &impl scripts::Invocation) -> Response<'app, 's, 'd, Self, R, ID> {
        let (source, keys, args) = (call.script(), call.keys(), call.arguments());
        let length = match encode::Length::eval(source, keys, args) {
            Ok(length) => length,
            Err(error) => return Command::rejected(self, error),
        };
        self.eval_sized(scripts::Prepared {
            source,
            keys,
            args,
            length,
        })
    }

    pub fn eval_sized<O>(
        self,
        call: scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
    ) -> Command<'app, 's, 'd, Self, O, ID> {
        let scripts::Prepared {
            source,
            keys,
            args,
            length,
        } = call;
        let out = match self.port.requests.sized(length) {
            Ok(out) => out,
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            encode::Writer::new(out).eval(source, keys, args),
            self.port.deadline,
        )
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
            reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>,
        >,
    > {
        dope_fiber::fiber!('d => async move {
            let prepared = prepared.map_err(crate::Error::Request)?;
            if prepared.wire_len().get() <= DIRECT {
                return Ok(self.eval_sized(prepared));
            }
            let scripts::Prepared {
                source,
                keys,
                args,
                length,
            } = prepared;
            let bound = self
                .port
                .requests
                .bind_bulk(length)
                .map_err(crate::Error::Request)?;
            let api::Acquired { frame, deadline } = acquire::Frame::new(self, bound).await?;
            Ok(Command::new(
                self,
                encode::Writer::new(frame).eval(source, keys, args),
                deadline,
            ))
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
