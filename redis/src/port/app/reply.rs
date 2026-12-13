use dope::{
    core::driver::{self, route},
    manifold::client::{close, conn},
};

use crate::{client, protocol};

pub(crate) fn reject<'d, const ID: u8>(
    port: &crate::Port<'_, 'd, ID>,
    failure: protocol::Failure,
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &protocol::ConnState<'_, '_, 'd, ID>,
    close: &impl close::Request,
    driver: &mut driver::Local<'d>,
) {
    use client::Failure;
    const STAGING: close::Reason = close::Reason::Capacity(close::Capacity::IngressStaging);
    let (cause, reason) = match failure {
        protocol::Failure::Invalid(error) => (Failure::Protocol(error), close::Reason::Protocol),
        protocol::Failure::FrameCapacity(error) => (Failure::ResponseFrameCapacity(error), STAGING),
        protocol::Failure::ValueCapacity(error) => (Failure::ResponseValueCapacity(error), STAGING),
    };
    let rule = close::Directive::with_policy(reason, state.phase().on_invalid());
    port.fail_reply(cause, id, rule, close, driver);
}
