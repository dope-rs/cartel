pub use cartel_gen::transaction;
pub mod api;
pub mod client;
pub mod init;
mod port;
pub use port::Port;
#[doc(hidden)]
pub mod protocol;
pub mod request;
pub mod value;

mod error;
pub use error::Error;

pub use cartel_core::{Bytes, deadline::RequestPhase};

use cartel_core::{deadline::Elapsed, reply::recv::attach};
use dope::core::driver::schedule::clock::timer;
use dope::core::{Errno, driver::route, executor::task::wait};
use dope::manifold::client::{attempt, close, conn, deadline};
use dope::manifold::{client::conn::open, network::conn::egress::reserve::exact, service};
use dope::net::link::egress;
use dope_fiber::reply::{order, usage};
use o3::{
    alloc,
    buffer::{hold, write::consume, write::consume::scope},
    depot::queue::indexed::shared,
    mem::{credit::fair, rc},
};
use protocol::parser::limit;
use value::reply::Failure;

type Endpoints<A> = service::Snapshot<service::Endpoint<A, A>>;
type ReplyFailure<'app, 'd, const ID: u8> = Failure<Error<'d, ID>, Bytes<'app, 'd>>;

#[derive(Clone, Copy, Debug)]
pub enum Block {
    Inactive,
    Pool,
    Queue(fair::Cause<usize>),
}

/// Borrows an exact failure without moving its response or wake capabilities.
///
/// Wait failures expose their existing cause projection. Their retained wake
/// capability remains in the original [`Error`].
#[derive(Debug)]
pub enum Diagnostic<'a, 'd, const ID: u8 = 0> {
    Input(&'a scope::Error),
    ParserWait(&'a shared::Bounds),
    Unavailable,
    ConnectionExhausted {
        key: &'a attempt::Id<'d, route::KeyTag<ID>>,
        cause: &'a open::Exhaustion,
    },
    Closed(&'a close::Reason),
    Receive(&'a Errno),
    Transmit(&'a conn::Transmit),
    Timeout(&'a deadline::Kind),
    RequestTimeout(&'a Elapsed),
    Protocol(&'a protocol::Error),
    Allocation,
    Exhausted(&'a alloc::Exhausted),
    Handshake(init::Failure<&'a [u8]>),
    InitReply(&'a init::Mismatch),
    UnexpectedResponse,
    ReplySlotEmpty,
    Reply(&'a attach::Error),
    Dispatch {
        blocked: &'a Block,
        wait: wait::Cause,
    },
    ResponseCapacity(&'a usage::Capacity),
    ResponseFront(&'a order::Front),
    Wait(wait::Cause),
    Deadline(&'a timer::Exhausted),
    Request(&'a request::Error),
    RequestEgress(&'a egress::Rejection),
    RequestReserve(&'a exact::Failure),
    ResponseFrameCapacity(&'a limit::Exceeded<limit::Frame>),
    ResponseRetain(&'a rc::Error),
    ResponseRetention(&'a hold::Error),
    ResponseStorageCapacity(&'a consume::Error),
    ResponseValueCapacity(&'a limit::Exceeded<limit::Value>),
}
