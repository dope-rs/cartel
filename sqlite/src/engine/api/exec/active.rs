use crate::{api, retry};
use api::{exec, stmt, work::Work};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_fiber::context;
use std::{pin, task};
use stmt::access::{Access, Authority};

#[inline(always)]
pub(super) fn step<'d, const FIRST: bool, A: Access, const N: usize>(
    statement: &mut stmt::Prepared<'_>,
    access: &A,
    transaction: exec::Tx<'_, N>,
    retry: &mut retry::raw::Loan<'_, 'd>,
    mut context: pin::Pin<&mut context::Context<'_, 'd>>,
) -> task::Poll<Result<stmt::Step, crate::Error>> {
    let work = retry.work();
    loop {
        let fault = {
            let _grant = match A::AUTHORIZATION {
                Authority::Plain => None,
                Authority::Control | Authority::Commit => Some(work.meter.grant()),
            };
            match statement.step(access, transaction, work) {
                Ok(_) if !work.available() => {
                    return task::Poll::Ready(Err(crate::Error::WorkExhausted));
                }
                Ok(step) => return task::Poll::Ready(Ok(step)),
                Err(fault) => fault.charged(work),
            }
        };
        if !fault.is_busy() {
            return task::Poll::Ready(Err(fault.error()));
        }
        if !FIRST || !work.available() {
            return task::Poll::Ready(Err(fault.busy()));
        }
        let (now, wake) = sample(context.as_mut());
        task::ready!(retry.defer::<true>(now, fault, wake))?;
    }
}

pub(super) fn reject<A: Access, const N: usize>(
    statement: &mut stmt::Prepared<'_>,
    access: &A,
    transaction: exec::Tx<'_, N>,
    work: &Work,
) {
    if let Err(fault) = statement.reset(access, transaction, work) {
        work.health.defer(fault.charged(work).error());
    }
}

pub(super) fn finish(retry: &mut retry::raw::Loan<'_, '_>) {
    retry.work().meter.finish();
    retry.finish();
}

pub(super) fn sample<'d>(
    mut context: pin::Pin<&mut context::Context<'_, 'd>>,
) -> (clock::Moment<'d>, wake::Waker<'d>) {
    let wake = context.as_ref().completion();
    let now = context.as_mut().driver().driver_ref().clock().now();
    (now, wake)
}
