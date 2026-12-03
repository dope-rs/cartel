use std::task::Poll;

use cartel_core::deadline;
use dope::core::driver::schedule::clock::{self, timer};
use dope::core::executor::task::context::Context;

pub enum Due<'d> {
    Fresh,
    Armed(clock::Deadline<'d>),
    Elapsed,
}

impl<'d> Due<'d> {
    pub(super) fn poll_expired(
        &mut self,
        alarm: &timer::Alarm<'d>,
        source: deadline::Source<'d>,
        ctx: &mut Context<'_, 'd>,
    ) -> Poll<()> {
        let now = ctx.driver().driver_ref().clock().now();
        let due = match *self {
            Self::Elapsed => return Poll::Ready(()),
            Self::Armed(due) => due,
            Self::Fresh => {
                let due = now.clamp_add(source.into_parts().1);
                *self = Self::Armed(due);
                due
            }
        };
        if now >= due {
            *self = Self::Elapsed;
            return Poll::Ready(());
        }
        let wake = ctx.completion();
        if alarm.poll_until(&due, now, wake).is_ready() {
            *self = Self::Elapsed;
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl<'d> From<deadline::Source<'d>> for Due<'d> {
    fn from(_: deadline::Source<'d>) -> Self {
        Self::Fresh
    }
}

impl<'d> From<timer::Alarm<'d, true>> for Due<'d> {
    fn from(alarm: timer::Alarm<'d, true>) -> Self {
        match alarm.into_parts().1 {
            Some(due) => Self::Armed(due),
            None => Self::Elapsed,
        }
    }
}
