use crate::protocol::parser::{frame, storage};
use cartel_core::frame::Buffer;
use dope::{
    core::driver::route,
    manifold::client::{
        close, conn,
        session::{codec, response, turns},
    },
};

use crate::{
    client::{
        self,
        logic::{Pending, init},
    },
    protocol,
};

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

fn accepts_frame(status: &conn::CloseStatus) -> bool {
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

pub(super) fn reject<'d, const ID: u8>(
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

type Context<'a, 'd, const ID: u8> =
    turns::Context<'a, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>;
type Item<'id, 's, 'd> = Result<
    codec::Parse<'id, response::Delivery<Pending<'s, 'd>>>,
    response::Delivery<Pending<'s, 'd>>,
>;

pub(super) fn frame<'id, 's, 'd, const ID: u8, const EXPECTED: i64, const COUNT: usize>(
    (port, ctx): (
        &crate::Port<'s, 'd, ID>,
        &mut Context<'_, 'd, ID>,
    ),
    end: frame::End<'id>,
    frame: frame::Stored<'s, 'd>,
    lane: storage::Lane<'s, 'd>,
) -> Item<'id, 's, 'd> {
    if !accepts_frame(&ctx.close_status()) {
        drop(frame);
        drop(lane);
    } else {
        match ctx.state.phase() {
            protocol::Phase::Init(step) => {
                init::response::<ID, EXPECTED, COUNT>(port, step, frame, ctx);
                drop(lane);
            }
            protocol::Phase::Offline
            | protocol::Phase::Advance(_)
            | protocol::Phase::Unsolicited => {
                port.fail_reply(client::Failure::UnexpectedResponse, ctx);
                drop(frame);
                drop(lane);
            }
            protocol::Phase::Ready => {
                if let Some(pending) = port.publish_reply(frame, lane, ctx) {
                    return Ok(codec::Parse::Item {
                        head: response::Delivery::Prepared(pending),
                        consumed: end,
                    });
                }
            }
        }
    }
    Ok(codec::Parse::Item {
        head: response::Delivery::Committed,
        consumed: end,
    })
}

pub(super) fn refuse<'id, 's, 'd, const ID: u8>(
    (port, ctx): (
        &crate::Port<'s, 'd, ID>,
        &mut Context<'_, 'd, ID>,
    ),
    error: frame::Refusal<'id>,
) -> Item<'id, 's, 'd> {
    let end = match error {
        frame::Refusal::Source(cause) => {
            if accepts_frame(&ctx.close_status()) {
                port.fail_reply(client::Failure::Input(cause), ctx);
            }
            return Err(response::Delivery::Committed);
        }
        frame::Refusal::Invalid(end, cause) => {
            reject(port, cause, ctx);
            end
        }
        frame::Refusal::Retain(end, error) => {
            if accepts_frame(&ctx.close_status()) {
                let cause = match ctx.state.phase() {
                    protocol::Phase::Offline => client::Failure::UnexpectedResponse,
                    _ => client::Failure::ResponseRetention(error),
                };
                port.fail_reply(cause, ctx);
            }
            end
        }
    };
    Ok(codec::Parse::Item {
        head: response::Delivery::Committed,
        consumed: end,
    })
}
