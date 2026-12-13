use crate::{
    Port,
    client::ops::scripts::Initial,
    port::app::Root,
    protocol::{
        self,
        parser::{self, frame::Plan},
    },
};
use dope::{
    core::driver::{self, route},
    manifold::client::{
        close, conn,
        session::response::{self, work},
    },
};
use std::task::Poll;

pub struct Pending<'s, 'd> {
    pub(in crate::protocol::parser) parsed: super::Parsed<'s, 'd>,
    pub(in crate::protocol::parser) frame: super::Retained<'d>,
    pub(in crate::protocol::parser) ends: parser::Tape<'s>,
}

impl Drop for Pending<'_, '_> {
    fn drop(&mut self) {
        self.parsed.discard((&mut self.frame, &mut self.ends));
        if self.parsed.amount.values().get() > 1 {
            self.parsed.storage.release();
        }
    }
}

impl<'r, 's: 'r, 'd: 's, P, I, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    response::Resume<
        'd,
        Plan<I, EXPECTED, COUNT, &'r P>,
        protocol::ConnState<'r, 's, 'd, ID>,
        route::KeyTag<ID>,
    > for Pending<'s, 'd>
where
    I: Initial + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    fn resume<A: work::Admission>(
        mut pending: response::Ready<'_, Self>,
        app: &mut Plan<I, EXPECTED, COUNT, &'r P>,
        state: &mut protocol::ConnState<'r, 's, 'd, ID>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        if work.admit().is_pending() {
            return;
        }
        let value = pending.get_mut();
        let port = app.root.port();
        let Ok(done) = value.parsed.publish(
            (port, port.routes.bound(id)),
            (&mut value.frame, &mut value.ends),
            (),
            (id, state),
            close,
            driver,
        );
        match done {
            Poll::Ready(()) => pending.clear(),
            Poll::Pending => pending.block(),
        }
    }
}
