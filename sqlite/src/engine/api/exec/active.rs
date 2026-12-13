use dope_core::driver::schedule::{clock, ready::wake};
use dope_fiber::task::context::Context;

pub(in crate::engine::api) fn sample<'d>(
    ctx: &mut Context<'_, 'd>,
) -> (clock::Moment<'d>, wake::Address<'d>) {
    let wake = ctx.completion();
    let now = ctx.driver().driver_ref().clock().now();
    (now, wake)
}
