use crate::{api, config, retry};
use api::{exec, stmt, work};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_fiber::context;
use o3::mem;
use std::{pin, task};
use stmt::access::{Access, Authority};
use work::guard::{Guard, call};

pub(crate) struct Active<'query, 'connection, 'd, P, A: Access> {
    pub(super) bound: stmt::Bound<'query, 'connection, P>,
    pub(super) guard: Guard<'query, call::Call>,
    pub(super) retry: retry::lease::Call<'query, 'd>,
    pub(super) transaction: exec::Tx<'query>,
    pub(super) access: A,
}

impl<'d, P, A: Access> Active<'_, '_, 'd, P, A> {
    pub(super) fn config(&self) -> &config::Config {
        self.retry.config()
    }

    pub(super) fn waiting(&self) -> bool {
        matches!(self.retry.wait(), retry::Wait::Pending)
    }

    pub(super) fn poll_retry(
        &mut self,
        context: pin::Pin<&mut context::Context<'_, 'd>>,
    ) -> task::Poll<Result<(), crate::Error>> {
        let (now, wake) = sample(context);
        self.retry.poll(now, wake)
    }

    #[inline(always)]
    pub(super) fn step<const FIRST: bool>(
        &mut self,
        mut context: pin::Pin<&mut context::Context<'_, 'd>>,
    ) -> task::Poll<Result<stmt::Step, crate::Error>> {
        let work = self.guard.work();
        loop {
            let fault = {
                let _grant = match A::AUTHORIZATION {
                    Authority::Plain => None,
                    Authority::Control | Authority::Commit => Some(work.meter.grant()),
                };
                let statement = self.bound.prepared();
                match statement.step(&self.access, self.transaction, work) {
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
            task::ready!(self.retry.defer(now, fault, wake))?;
        }
    }
}

impl<P, A: Access> mem::Return for Active<'_, '_, '_, P, A> {
    type Item = ();

    fn return_item(mut self, (): Self::Item) {
        let _scope = self.guard.work().heap.enter();
        if self.waiting() {
            self.bound.prepared().clear_for(&self.access);
        } else {
            self.guard.reject(self.bound.prepared(), self.transaction, &self.access);
        }
    }
}

fn sample<'d>(
    mut context: pin::Pin<&mut context::Context<'_, 'd>>,
) -> (clock::Moment<'d>, wake::Waker<'d>) {
    let wake = context.as_ref().completion();
    let now = context.as_mut().driver().driver_ref().clock().now();
    (now, wake)
}
