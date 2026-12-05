use crate::{api, catalogs, config, retry, sys};
use api::{exec, stmt, work::Work};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::task::context::Context;
use std::task;
use stmt::control::Program;

pub(super) fn step<'d, const FIRST: bool, I: catalogs::Catalog, C: Program<I>, const N: usize>(
    stmt: &mut stmt::Prepared<'_>,
    txn: exec::Tx<'_, N>,
    retry: &mut retry::Slot<'d>,
    work: &Work,
    limits: &config::Contention,
    context: &mut Context<'_, 'd>,
) -> task::Poll<Result<sys::Step, crate::Error>> {
    loop {
        let fault = {
            let _grant = if C::CONTROL {
                Some(work.meter.grant())
            } else {
                None
            };
            match stmt.step::<I, C, N>(txn, work) {
                Ok(_) if !work.meter.has_budget() => {
                    return task::Poll::Ready(Err(crate::Error::WorkExhausted));
                }
                Ok(step) => return task::Poll::Ready(Ok(step)),
                Err(fault) => fault.charged(work),
            }
        };
        if !fault.is_busy() {
            return task::Poll::Ready(Err(fault.error()));
        }
        if !FIRST || !work.meter.has_budget() {
            return task::Poll::Ready(Err(fault.busy()));
        }
        let (now, wake) = sample(context);
        task::ready!(retry.defer(limits, now, fault, wake))?;
    }
}

pub(super) fn reject<I: catalogs::Catalog, C: Program<I>, const N: usize>(
    stmt: &mut stmt::Prepared<'_>,
    txn: exec::Tx<'_, N>,
    work: &Work,
) {
    if let Err(fault) = stmt.reset::<I, C, N>(txn, work) {
        work.health.defer(fault.charged(work).error());
    }
}

pub(super) fn finish(work: &Work, retry: &mut retry::Slot<'_>) {
    work.meter.finish();
    retry.finish();
}

pub(super) fn sample<'d>(context: &mut Context<'_, 'd>) -> (clock::Moment<'d>, wake::Waker<'d>) {
    let wake = context.completion();
    let now = context.driver().driver_ref().clock().now();
    (now, wake)
}
