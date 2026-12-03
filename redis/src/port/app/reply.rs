use dope::{
    core::driver::{self, route},
    manifold::client::{close, conn},
};

use crate::{client, protocol};

pub(crate) fn can_read(status: &conn::CloseStatus) -> bool {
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
    if can_read(&status)
        || matches!(status, conn::CloseStatus::Closing(conn::ClosePhase::Retiring, rule)
            if matches!(rule.reason(), close::Reason::Remote))
    {
        port.fail_reply(client::Failure::protocol(failure), id, state, close, driver);
    }
}
