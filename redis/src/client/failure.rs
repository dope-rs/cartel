use std::mem;

use cartel_core::{
    deadline::Elapsed,
    reply::{order, usage},
};
use dope::{
    core::Errno,
    manifold::{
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
    pub(crate) fn from_close(reason: close::Reason) -> Self {
        if let close::Reason::Timeout(kind) = reason {
            Self::Timeout(kind)
        } else {
            Self::Closed(reason)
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
