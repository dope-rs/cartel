use crate::{
    Port,
    client::{self, ops::scripts::Initial},
    port::app::Root,
    protocol::{
        self, Phase,
        parser::frame::{Plan, start::begin},
    },
};
use cartel_core::frame::Buffer;
use dope::{
    core::driver::route,
    manifold::client::{
        app,
        close::{self, Request as _},
        conn, session,
    },
};

impl<
    'r,
    's: 'r,
    'd: 's,
    P,
    I: Initial + Unpin + 'r,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Prepare<'d, protocol::ConnState<'r, 's, 'd>, Buffer, route::KeyTag<ID>>
    for &Plan<I, EXPECTED, COUNT, &'r P>
where
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    fn prepare(
        self,
        out: app::Output<'_, 'd, protocol::ConnState<'r, 's, 'd>, Buffer, route::KeyTag<ID>>,
    ) {
        let app::Output {
            id,
            state,
            close,
            queue,
            driver,
            input,
        } = out;
        let port = self.root.port();
        if input == session::Input::Partial && state.sideband != protocol::Sideband::Reply {
            port.activity.wake_send();
            return;
        }
        let phase = state.phase();
        match phase {
            Phase::Advance(step) => {
                if !matches!(close.status(), conn::CloseStatus::Open) {
                    return;
                }
                match input {
                    session::Input::Empty => {
                        return begin(port, self.next(step), id, state, close, queue, driver);
                    }
                    session::Input::Partial => {}
                    session::Input::Yield | session::Input::Blocked => return,
                }
            }
            Phase::Unsolicited => {
                if input != session::Input::Partial
                    || !matches!(close.status(), conn::CloseStatus::Open)
                {
                    return;
                }
            }
            Phase::Offline | Phase::Init(_) | Phase::Ready(_) => {
                if input != session::Input::Partial
                    || state.frontier().is_some()
                    || !matches!(port.routes.bound(id), Some((_, Some(_))))
                {
                    port.activity.wake_send();
                    return;
                }
            }
        }
        let rule = close::Directive::with_policy(close::Reason::Protocol, phase.on_invalid());
        port.fail_reply(client::Failure::UnexpectedResponse, id, rule, close, driver);
    }
}
