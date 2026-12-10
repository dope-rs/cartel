use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::task::context::Context;

pub(in crate::engine::api) fn sample<'d>(
    context: &mut Context<'_, 'd>,
) -> (clock::Moment<'d>, wake::Waker<'d>) {
    let wake = context.completion();
    let now = context.driver().driver_ref().clock().now();
    (now, wake)
}
