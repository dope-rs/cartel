use std::{pin::Pin, task::Poll};

use cartel_core::deadline;
use dope::core::driver::schedule::clock::{self, timer};
use dope_fiber::context;
use o3::base::time::Positive;

enum BudgetState<'d> {
    Fresh(Positive),
    Armed(clock::Deadline<'d>),
    Elapsed,
}

pub(in crate::api) struct Budget<'d> {
    pub(super) timer: timer::Timer<'d>,
    state: BudgetState<'d>,
}

impl<'d> Budget<'d> {
    pub(super) fn poll_expired(
        &mut self,
        alarm: &timer::Alarm<'d>,
        mut ctx: Pin<&mut context::Context<'_, 'd>>,
    ) -> Poll<()> {
        let now = ctx.as_mut().driver().driver_ref().clock().now();
        let due = match self.state {
            BudgetState::Elapsed => return Poll::Ready(()),
            BudgetState::Armed(due) => due,
            BudgetState::Fresh(window) => {
                let due = now.clamp_add(window);
                self.state = BudgetState::Armed(due);
                due
            }
        };
        if now >= due {
            self.state = BudgetState::Elapsed;
            return Poll::Ready(());
        }
        let wake = ctx.as_ref().completion();
        if alarm.poll_until(&due, now, wake).is_ready() {
            self.state = BudgetState::Elapsed;
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl<'d> From<deadline::Source<'d>> for Budget<'d> {
    fn from(source: deadline::Source<'d>) -> Self {
        let (timer, window) = source.into_parts();
        Self {
            timer,
            state: BudgetState::Fresh(window),
        }
    }
}

impl<'d> From<timer::Alarm<'d, true>> for Budget<'d> {
    fn from(alarm: timer::Alarm<'d, true>) -> Self {
        let (timer, state) = alarm.into_parts();
        let state = match state {
            Some(due) => BudgetState::Armed(due),
            None => BudgetState::Elapsed,
        };
        Self { timer, state }
    }
}
