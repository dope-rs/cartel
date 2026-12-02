use dope::{
    core::driver::{self, route},
    manifold::client::{close, conn},
};

use crate::{client, protocol};

impl<'s, 'd, const ID: u8> crate::Port<'s, 'd, ID> {
    pub(crate) fn fail_reply(
        &self,
        cause: client::Failure<'d>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let policy = match state.phase() {
            protocol::Phase::Init(_)
            | protocol::Phase::Advance(_)
            | protocol::Phase::Unsolicited => cause.start_policy(),
            protocol::Phase::Offline | protocol::Phase::Ready => close::Policy::Reconnect,
        };
        close.request(close::Directive::with_policy(cause.close_reason(), policy));
        self.fail(id, cause, driver.region_token());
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
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &protocol::ConnState,
    close: &impl close::Request,
    driver: &mut driver::Local<'d>,
) {
    let status = close.status();
    if accepts_frame(&status)
        || matches!(status, conn::CloseStatus::Closing(conn::ClosePhase::Retiring, rule)
            if matches!(rule.reason(), close::Reason::Remote))
    {
        port.fail_reply(client::Failure::protocol(failure), id, state, close, driver);
    }
}
