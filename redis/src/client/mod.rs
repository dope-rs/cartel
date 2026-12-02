//! Redis client capabilities issued by an exact protocol session.
//!
//! Driver storage cannot mint a client before attachment:
//!

use o3::buffer::storage::Shared;
use dope::core::{Errno, driver::result::SubmitCause};

use o3::buffer::write::consume::scope;
use o3::buffer::{hold, resident};

use crate::api;
use crate::protocol::{self, parser};
use crate::request;
use crate::value::{self, reply};
use cartel_core::{
    deadline::Elapsed,
    reply::{order, usage},
};
use dope::core::{client, executor::task::Fiber};
use dope::manifold::network::connection::egress::reserve::exact;
use dope::manifold::{
    app::receive,
    client::{close, conn::Transmit, deadline},
};
use dope::net::link::egress;
use parser::limit;
use std::mem;

pub mod conn;
pub mod connect;
pub(crate) mod logic;
mod node;
pub mod nonempty;
pub mod ops;
pub mod plan;
pub mod settings;

pub use crate::port::schedule::plan::Command;
use conn::acquire;
pub(crate) use logic::Root;
pub use node::{Host, Node};

pub(super) const CONNECTOR_CONNECTION_LIMIT: usize = u32::MAX as usize;

pub type ReplyError<'app, 'd, const ID: u8 = 0> =
    reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>;

pub(crate) enum Failure<'d> {
    Input(scope::Error),
    Closed(close::Reason),
    Receive(Errno),
    Transmit(Transmit),
    Timeout(deadline::Kind),
    RequestTimeout(Elapsed),
    Protocol(protocol::Error),
    Handshake(crate::init::Failure<Shared<resident::State<'d>>>),
    InitReply(crate::init::Mismatch),
    UnexpectedResponse,
    ResponseCapacity(usage::Capacity),
    ResponseFront(order::Front),
    Request(request::Error),
    RequestEgress(egress::Rejection),
    RequestReserve(exact::Failure),
    ResponseFrameCapacity(limit::Exceeded<limit::Frame>),
    ResponseRetention(hold::Error),
    ResponseValueCapacity(limit::Exceeded<limit::Value>),
}

impl<'d> Failure<'d> {
    pub(crate) const fn protocol(error: protocol::Failure) -> Self {
        match error {
            protocol::Failure::Invalid(error) => Self::Protocol(error),
            protocol::Failure::FrameCapacity(error) => Self::ResponseFrameCapacity(error),
            protocol::Failure::ValueCapacity(error) => Self::ResponseValueCapacity(error),
        }
    }

    pub(crate) fn from_close(reason: close::Reason) -> Self {
        if let close::Reason::Timeout(kind) = reason {
            Self::Timeout(kind)
        } else {
            Self::Closed(reason)
        }
    }

    pub(crate) fn close_reason(&self) -> close::Reason {
        match self {
            Self::Closed(reason) => *reason,
            Self::Receive(_) => close::Reason::Transport,
            Self::Transmit(Transmit::Rejected(failure)) => match failure.into_error().cause() {
                SubmitCause::Full => close::Reason::Capacity(close::Capacity::Transport),
                SubmitCause::IdentityExhausted => {
                    close::Reason::Capacity(close::Capacity::IdentityExhausted)
                }
            },
            Self::Transmit(Transmit::Io(_) | Transmit::Invalid(_)) => close::Reason::Transport,
            Self::Timeout(kind) => close::Reason::Timeout(*kind),
            Self::RequestTimeout(_) => close::Reason::Timeout(deadline::Kind::Inbound),
            Self::Input(_)
            | Self::Protocol(_)
            | Self::Handshake(_)
            | Self::InitReply(_)
            | Self::UnexpectedResponse
            | Self::ResponseFront(_) => close::Reason::Protocol,
            Self::ResponseCapacity(_) => close::Reason::Capacity(close::Capacity::IngressRetention),
            Self::ResponseRetention(error) => receive::Failure::Hold(*error).into(),
            Self::ResponseFrameCapacity(_) | Self::ResponseValueCapacity(_) => {
                close::Reason::Capacity(close::Capacity::IngressStaging)
            }
            Self::RequestEgress(error) => match error {
                egress::Rejection::Empty(_) | egress::Rejection::Changed { .. } => {
                    close::Reason::Local(close::LocalOrigin::ResourceFailure)
                }
                egress::Rejection::LaneUnavailable => close::Reason::Transport,
                egress::Rejection::Transfer(_)
                | egress::Rejection::Resident(_)
                | egress::Rejection::LaneCapacity { .. }
                | egress::Rejection::BatchCapacity { .. }
                | egress::Rejection::Capacity { .. } => {
                    close::Reason::Capacity(close::Capacity::Transport)
                }
            },
            Self::RequestReserve(_) => close::Reason::Capacity(close::Capacity::Transport),
            Self::Request(_) => close::Reason::Local(close::LocalOrigin::ResourceFailure),
        }
    }

    pub(crate) fn start_policy(&self) -> close::Policy {
        match self {
            Self::Transmit(_) => match self.close_reason() {
                close::Reason::Capacity(close::Capacity::IdentityExhausted) => {
                    close::Policy::Permanent
                }
                _ => close::Policy::Reconnect,
            },
            Self::Request(request::Error::Entries { .. }) => close::Policy::Reconnect,
            Self::Input(_)
            | Self::Protocol(_)
            | Self::Handshake(_)
            | Self::InitReply(_)
            | Self::UnexpectedResponse
            | Self::Request(_)
            | Self::ResponseFrameCapacity(_)
            | Self::ResponseValueCapacity(_) => close::Policy::Permanent,
            Self::RequestEgress(
                egress::Rejection::LaneCapacity { .. }
                | egress::Rejection::BatchCapacity { .. }
                | egress::Rejection::Capacity { .. },
            )
            | Self::RequestReserve(_) => close::Policy::Permanent,
            Self::Closed(_)
            | Self::Receive(_)
            | Self::Timeout(_)
            | Self::RequestTimeout(_)
            | Self::ResponseCapacity(_)
            | Self::ResponseFront(_)
            | Self::RequestEgress(
                egress::Rejection::Empty(_)
                | egress::Rejection::Changed { .. }
                | egress::Rejection::LaneUnavailable
                | egress::Rejection::Transfer(_)
                | egress::Rejection::Resident(_),
            )
            | Self::ResponseRetention(_) => close::Policy::Reconnect,
        }
    }

    pub(crate) fn into_error<const ID: u8>(self) -> crate::Error<'d, ID> {
        match self {
            Self::Input(cause) => crate::Error::Input(cause),
            Self::Closed(reason) => crate::Error::Closed(reason),
            Self::Receive(error) => crate::Error::Receive(error),
            Self::Transmit(error) => crate::Error::Transmit(error),
            Self::Timeout(kind) => crate::Error::Timeout(kind),
            Self::RequestTimeout(due) => crate::Error::RequestTimeout(due),
            Self::Protocol(error) => crate::Error::Protocol(error),
            Self::Handshake(error) => crate::Error::Handshake(error),
            Self::InitReply(error) => crate::Error::InitReply(error),
            Self::UnexpectedResponse => crate::Error::UnexpectedResponse,
            Self::ResponseCapacity(cause) => crate::Error::ResponseCapacity(cause),
            Self::ResponseFront(front) => crate::Error::ResponseFront(front),
            Self::Request(error) => crate::Error::Request(error),
            Self::RequestEgress(cause) => crate::Error::RequestEgress(cause),
            Self::RequestReserve(cause) => crate::Error::RequestReserve(cause),
            Self::ResponseFrameCapacity(error) => crate::Error::ResponseFrameCapacity(error),
            Self::ResponseRetention(error) => crate::Error::ResponseRetention(error),
            Self::ResponseValueCapacity(error) => crate::Error::ResponseValueCapacity(error),
        }
    }
}

impl usage::Footprint for Failure<'_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        match self {
            Self::Handshake(error) => match &error.frame {
                Ok(frame) => usage::Usage::new(usage::Bytes::new(frame.len()), usage::Values::ZERO),
                Err(_) => usage::Usage::ZERO,
            },
            _ => usage::Usage::ZERO,
        }
    }
}

impl<'d> From<&Failure<'d>> for Failure<'d> {
    fn from(cause: &Failure<'d>) -> Self {
        match cause {
            Self::Input(error) => Self::Input(*error),
            Self::Closed(reason) => Self::Closed(*reason),
            Self::Receive(error) => Self::Receive(*error),
            Self::Transmit(error) => Self::Transmit(*error),
            Self::Timeout(kind) => Self::Timeout(*kind),
            Self::RequestTimeout(error) => Self::RequestTimeout(*error),
            Self::Protocol(error) => Self::Protocol(*error),
            Self::Handshake(error) => Self::Handshake(error.observe()),
            Self::InitReply(error) => Self::InitReply(*error),
            Self::UnexpectedResponse => Self::UnexpectedResponse,
            Self::ResponseCapacity(error) => Self::ResponseCapacity(*error),
            Self::ResponseFront(error) => Self::ResponseFront(*error),
            Self::Request(error) => Self::Request(*error),
            Self::RequestEgress(error) => Self::RequestEgress(*error),
            Self::RequestReserve(error) => Self::RequestReserve(*error),
            Self::ResponseFrameCapacity(error) => Self::ResponseFrameCapacity(*error),
            Self::ResponseRetention(error) => Self::ResponseRetention(*error),
            Self::ResponseValueCapacity(error) => Self::ResponseValueCapacity(*error),
        }
    }
}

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

impl<B: ?Sized, const ID: u8> o3::mem::Return for Redis<'_, '_, '_, B, ID> {
    type Item = o3::buffer::pool::Span;

    fn return_item(self, frame: Self::Item) {
        self.port.discard(frame);
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> {
    pub fn acquire(
        self,
    ) -> impl Fiber<'d, Output = Result<api::Acquired<'d, Self>, crate::Error<'d, ID>>> {
        acquire::Frame::new(self, &self.port.requests.direct)
    }

    pub fn try_acquire_bulk(
        self,
        required: std::num::NonZero<usize>,
    ) -> Result<
        impl Fiber<'d, Output = Result<api::Acquired<'d, Self>, crate::Error<'d, ID>>>,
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

    pub fn prepare<O, const DIRECT: usize>(
        self,
        call: &impl ops::scripts::Invocation,
    ) -> impl Fiber<'d, Output = Result<Command<'app, 's, 'd, Self, O, ID>, ReplyError<'app, 'd, ID>>>
    {
        self.encode::<O, DIRECT>(call.prepare())
    }

    pub fn encode<O, const DIRECT: usize>(
        self,
        prepared: Result<
            ops::scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
            request::Error,
        >,
    ) -> impl Fiber<'d, Output = Result<Command<'app, 's, 'd, Self, O, ID>, ReplyError<'app, 'd, ID>>>
    {
        dope_fiber::fiber!('d => async move {
            let prepared = prepared.map_err(crate::Error::Request)?;
            if prepared.wire_len().get() <= DIRECT {
                return Ok(self.eval_prepared(prepared));
            }
            let ops::scripts::Prepared {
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
            let api::client::Acquired { frame, deadline } = acquire::Frame::new(self, bound).await?;
            Ok(Command::new(
                self,
                request::encode::write::script::eval(
                    request::encode::Writer::new(frame),
                    source,
                    keys,
                    args,
                ),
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
    assert!(mem::size_of::<egress::Rejection>() == 7 * word);
    assert!(mem::size_of::<Failure<'static>>() == mem::size_of::<egress::Rejection>());
    assert!(mem::size_of::<Option<Failure<'static>>>() == mem::size_of::<Failure<'static>>());
    assert!(mem::size_of::<Redis<'static, 'static, 'static, ()>>() == word);
    assert!(mem::align_of::<Redis<'static, 'static, 'static, ()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Redis<'static, 'static, 'static, ()>>>() == word);
    assert!(!mem::needs_drop::<Redis<'static, 'static, 'static, ()>>());
};

type Snapshot<E> = service::Snapshot<
    service::Endpoint<
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
    >,
>;

use dope::manifold::{app::env, service};
use dope::net;
