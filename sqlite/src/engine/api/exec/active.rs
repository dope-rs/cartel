use crate::{api, catalogs};
use api::work::Work;
use api::{exec, stmt};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::task::context::Context;
use stmt::control::Program;

pub(super) fn reject<I: catalogs::Catalog, C: Program<I>, const N: usize>(
    stmt: &mut stmt::Prepared<'_>,
    txn: exec::Tx<'_, N>,
    work: &Work,
) {
    if let Err(fault) = stmt.reset::<I, C, N>(txn, work) {
        work.health.defer(fault.charged(work).error());
    }
}

pub(super) fn sample<'d>(context: &mut Context<'_, 'd>) -> (clock::Moment<'d>, wake::Waker<'d>) {
    let wake = context.completion();
    let now = context.driver().driver_ref().clock().now();
    (now, wake)
}
