use std::mem;

use cartel_core::{
    deadline::Elapsed,
    reply::{order, usage},
};
use dope::{
    core::{Errno, driver::result::SubmitCause},
    manifold::{
        app::receive,
        client::{close, conn::Transmit, deadline},
        network::conn::egress::reserve::exact,
    },
    net::link::egress,
};
use o3::buffer::{hold, resident, storage::Shared};

use crate::{init, protocol, protocol::parser::limit, request};

pub(crate) enum Recorded<'d> {
    Reply(Failure),
    Handshake(init::Failure<Shared<resident::State<'d>>>),
}

impl From<Failure> for Recorded<'_> {
    fn from(cause: Failure) -> Self {
        Self::Reply(cause)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Failure {
    Closed(close::Reason),
    Receive(Errno),
    Transmit(Transmit),
    Timeout(deadline::Kind),
    RequestTimeout(Elapsed),
    Protocol(protocol::Error),
    InitReply(init::Mismatch),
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

impl Failure {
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
            Self::Protocol(_)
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
            Self::Protocol(_)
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
}

impl From<&Self> for Failure {
    fn from(cause: &Self) -> Self {
        *cause
    }
}

const _: () = {
    assert!(mem::size_of::<egress::Rejection>() == 7 * mem::size_of::<usize>());
    assert!(mem::size_of::<Failure>() == mem::size_of::<egress::Rejection>());
    assert!(mem::size_of::<Option<Recorded<'_>>>() == mem::size_of::<Failure>());
};
