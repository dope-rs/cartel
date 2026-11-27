use cartel_core::frame::Buffer;
use dope::{
    core::driver::route,
    manifold::client::{close, conn, session::turns},
};

use crate::{client, protocol};

impl<'s, 'd, const ID: u8> crate::Port<'s, 'd, ID> {
    pub(crate) fn fail_reply(
        &self,
        cause: client::Failure<'d>,
        ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) {
        let policy = match ctx.state.phase() {
            protocol::Phase::Init(_)
            | protocol::Phase::Advance(_)
            | protocol::Phase::Unsolicited => cause.start_policy(),
            protocol::Phase::Offline | protocol::Phase::Ready => close::Policy::Reconnect,
        };
        ctx.request(close::Directive::with_policy(cause.close_reason(), policy));
        self.fail(ctx.conn_id, cause, ctx.region());
    }
}

pub(crate) fn accepts_frame(status: &conn::CloseStatus) -> bool {
    matches!(
        status,
        conn::CloseStatus::Open
            | conn::CloseStatus::Closing(
                conn::ClosePhase::Withdrawing
                    | conn::ClosePhase::Requested
                    | conn::ClosePhase::Quarantining,
                _,
            )
    )
}

pub(crate) fn reject<'d, const ID: u8>(
    port: &crate::Port<'_, 'd, ID>,
    failure: protocol::Failure,
    ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
) {
    let status = ctx.close_status();
    if accepts_frame(&status)
        || matches!(status, conn::CloseStatus::Closing(conn::ClosePhase::Retiring, rule)
            if matches!(rule.reason(), close::Reason::Remote))
    {
        port.fail_reply(client::Failure::protocol(failure), ctx);
    }
}
