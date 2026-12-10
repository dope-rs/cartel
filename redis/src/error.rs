use dope::core::{Errno, driver::route, executor::task::wait};
use o3::buffer::storage::Shared;
use o3::buffer::write::consume::scope;
use o3::depot::queue::indexed::shared;
use o3::{
    alloc,
    buffer::{hold, resident, storage, write::consume},
    mem::rc,
};
use std::{borrow::Borrow, fmt};

use crate::{client::Failure, init, protocol, protocol::parser::limit, request};
use cartel_core::{deadline::Elapsed, reply::recv::attach};
use dope::core::driver::schedule::clock::timer;
use dope::manifold::client::{attempt, close, conn, deadline};
use dope::manifold::{client::conn::open, network::conn::egress::reserve::exact};
use dope::net::link::egress;
use dope_fiber::reply::{order, usage};

use crate::{Block, Diagnostic};

/// The originating driver and route identity remain invariant through reporting.
pub enum Error<'d, const ID: u8 = 0> {
    Input(scope::Error),
    ParserWait(shared::Bounds),
    Unavailable,
    ConnectionExhausted {
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: open::Exhaustion,
    },
    Closed(close::Reason),
    Receive(Errno),
    Transmit(conn::Transmit),
    Timeout(deadline::Kind),
    RequestTimeout(Elapsed),
    Protocol(protocol::Error),
    Allocation(alloc::Error),
    Exhausted(alloc::Exhausted),
    Handshake(init::Failure<Shared<resident::State<'d>>>),
    InitReply(init::Mismatch),
    UnexpectedResponse,
    ReplySlotEmpty,
    Reply(attach::Error),
    Dispatch {
        blocked: Block,
        wait: wait::Error<'d>,
    },
    ResponseCapacity(usage::Capacity),
    ResponseFront(order::Front),
    Wait(wait::Error<'d>),
    Deadline(timer::Exhausted),
    Request(request::Error),
    RequestEgress(egress::Rejection),
    RequestReserve(exact::Failure),
    ResponseFrameCapacity(limit::Exceeded<limit::Frame>),
    ResponseRetain(rc::Error),
    ResponseRetention(hold::Error),
    ResponseStorageCapacity(consume::Error),
    ResponseValueCapacity(limit::Exceeded<limit::Value>),
}

impl<const ID: u8> fmt::Debug for Error<'_, ID> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.diagnostic().fmt(f)
    }
}

impl<'d, const ID: u8> Error<'d, ID> {
    pub fn diagnostic(&self) -> Diagnostic<'_, 'd, ID> {
        match self {
            Self::Input(error) => Diagnostic::Input(error),
            Self::ParserWait(error) => Diagnostic::ParserWait(error),
            Self::Unavailable => Diagnostic::Unavailable,
            Self::ConnectionExhausted { key, cause } => {
                Diagnostic::ConnectionExhausted { key, cause }
            }
            Self::Closed(error) => Diagnostic::Closed(error),
            Self::Receive(error) => Diagnostic::Receive(error),
            Self::Transmit(error) => Diagnostic::Transmit(error),
            Self::Timeout(error) => Diagnostic::Timeout(error),
            Self::RequestTimeout(error) => Diagnostic::RequestTimeout(error),
            Self::Protocol(error) => Diagnostic::Protocol(error),
            Self::Allocation(error) => Diagnostic::Allocation(error),
            Self::Exhausted(error) => Diagnostic::Exhausted(error),
            Self::Handshake(error) => Diagnostic::Handshake(error.as_ref()),
            Self::InitReply(error) => Diagnostic::InitReply(error),
            Self::UnexpectedResponse => Diagnostic::UnexpectedResponse,
            Self::ReplySlotEmpty => Diagnostic::ReplySlotEmpty,
            Self::Reply(error) => Diagnostic::Reply(error),
            Self::Dispatch { blocked, wait } => Diagnostic::Dispatch {
                blocked,
                wait: wait.cause(),
            },
            Self::ResponseCapacity(error) => Diagnostic::ResponseCapacity(error),
            Self::ResponseFront(error) => Diagnostic::ResponseFront(error),
            Self::Wait(error) => Diagnostic::Wait(error.cause()),
            Self::Deadline(error) => Diagnostic::Deadline(error),
            Self::Request(error) => Diagnostic::Request(error),
            Self::RequestEgress(error) => Diagnostic::RequestEgress(error),
            Self::RequestReserve(error) => Diagnostic::RequestReserve(error),
            Self::ResponseFrameCapacity(error) => Diagnostic::ResponseFrameCapacity(error),
            Self::ResponseRetain(error) => Diagnostic::ResponseRetain(error),
            Self::ResponseRetention(error) => Diagnostic::ResponseRetention(error),
            Self::ResponseStorageCapacity(error) => Diagnostic::ResponseStorageCapacity(error),
            Self::ResponseValueCapacity(error) => Diagnostic::ResponseValueCapacity(error),
        }
    }
}

impl<F: Borrow<Failure>, const ID: u8> From<F> for Error<'_, ID> {
    fn from(failure: F) -> Self {
        match *failure.borrow() {
            Failure::Closed(reason) => Self::Closed(reason),
            Failure::Receive(error) => Self::Receive(error),
            Failure::Transmit(error) => Self::Transmit(error),
            Failure::Timeout(kind) => Self::Timeout(kind),
            Failure::RequestTimeout(due) => Self::RequestTimeout(due),
            Failure::Protocol(error) => Self::Protocol(error),
            Failure::InitReply(error) => Self::InitReply(error),
            Failure::UnexpectedResponse => Self::UnexpectedResponse,
            Failure::ResponseCapacity(cause) => Self::ResponseCapacity(cause),
            Failure::ResponseFront(front) => Self::ResponseFront(front),
            Failure::Request(error) => Self::Request(error),
            Failure::RequestEgress(cause) => Self::RequestEgress(cause),
            Failure::RequestReserve(cause) => Self::RequestReserve(cause),
            Failure::ResponseFrameCapacity(error) => Self::ResponseFrameCapacity(error),
            Failure::ResponseRetention(error) => Self::ResponseRetention(error),
            Failure::ResponseValueCapacity(error) => Self::ResponseValueCapacity(error),
        }
    }
}

impl<const ID: u8> From<rc::Error> for Error<'_, ID> {
    fn from(cause: rc::Error) -> Self {
        Self::ResponseRetain(cause)
    }
}

impl<const ID: u8> From<Elapsed> for Error<'_, ID> {
    fn from(due: Elapsed) -> Self {
        Self::RequestTimeout(due)
    }
}

impl<const ID: u8> From<request::Error> for Error<'_, ID> {
    fn from(error: request::Error) -> Self {
        Self::Request(error)
    }
}

impl<const ID: u8> From<storage::AllocError> for Error<'_, ID> {
    fn from(error: storage::AllocError) -> Self {
        match error {
            storage::AllocError::Capacity(error) => Self::ResponseStorageCapacity(error),
            storage::AllocError::Exhausted(error) => Self::Exhausted(error),
        }
    }
}
