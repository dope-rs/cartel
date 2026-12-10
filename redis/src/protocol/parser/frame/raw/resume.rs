use crate::{
    Port,
    client::ops::scripts::Initial,
    port::app::Root,
    protocol::{
        self,
        parser::frame::{self, Plan},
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

impl<'r, 's: 'r, 'd: 's, P, I, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    response::Resume<
        'd,
        Plan<I, EXPECTED, COUNT, &'r P>,
        protocol::ConnState<'r, 's, 'd>,
        route::KeyTag<ID>,
    > for frame::raw::Pending<'s, 'd>
where
    I: Initial + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Plan<I, EXPECTED, COUNT, &'r P>,
        state: &mut protocol::ConnState<'r, 's, 'd>,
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
        // SAFETY: this pending record carries the original root, charge and tape pool.
        let Ok(done) = unsafe {
            value.parsed.publish::<ID, ()>(
                (port, port.routes.bound(id)),
                (&mut value.frame, &mut value.ends),
                (),
                (id, state),
                close,
                driver,
            )
        };
        match done {
            Poll::Ready(()) => {
                value.release_lane();
                // SAFETY: both payloads and the owned parser lane have been released.
                unsafe { pending.release() };
            }
            Poll::Pending => pending.block(),
        }
    }
}
