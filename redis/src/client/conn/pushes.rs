use crate::{
    ReplyFailure,
    client::conn::Connection,
    port::Listen,
    protocol::parser::frame::{Reply, Response},
    value::Event,
};
use dope::core::executor::task::{Fiber, context::PollCall, wait};
use std::task::Poll;

pub struct Subscription<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    listen: Listen<'app, 's, 'd>,
    conn: Connection<'app, 's, 'd, B, ID>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Subscription<'app, 's, 'd, B, ID> {
    pub(super) fn new(conn: Connection<'app, 's, 'd, B, ID>) -> Self {
        Self {
            listen: Listen::default(),
            conn,
        }
    }

    pub fn recv(
        &mut self,
    ) -> impl Fiber<'d, Output = Result<Reply<'s, 'app, 'd, ID>, ReplyFailure<'app, 'd, ID>>> {
        Recv {
            sub: self,
            waiter: wait::Waiter::new(),
        }
    }
}

#[pin_project::pin_project]
struct Recv<'a, 'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    sub: &'a mut Subscription<'app, 's, 'd, B, ID>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Fiber<'d> for Recv<'_, 'app, 's, 'd, B, ID> {
    type Output = Result<Reply<'s, 'app, 'd, ID>, ReplyFailure<'app, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let sub = this.sub;
        sub.listen
            .poll(sub.conn.as_ref(), &sub.conn.slot, this.waiter.as_ref(), cx)
    }
}

pub(super) fn is_ack<const ID: u8>(reply: &Response<'_, '_, '_, ID>, channel: &[u8]) -> bool {
    let Event::Array(array) = reply.value() else {
        return false;
    };
    let mut reader = array.reader();
    matches!(
        reader.next_event(),
        Some(Event::Status(b"subscribe") | Event::Bulk(b"subscribe"))
    ) && matches!(reader.next_event(), Some(Event::Bulk(name)) if name == channel)
        && matches!(reader.next_event(), Some(Event::Integer(1)))
        && reader.finish().is_ok()
}
