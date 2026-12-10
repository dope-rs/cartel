use std::task::{Poll, ready};
use std::{borrow::Borrow, time::Duration};

use dope::core::driver::schedule::clock::timer;
use dope::core::executor::task::context::Context;
use o3::base::time::Positive;

/// The bounded operation phase in which an absolute request deadline elapsed.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum RequestPhase {
    Admission,
    Response,
    Settlement,
    Lease,
    Contention,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct Elapsed {
    phase: RequestPhase,
}

impl Elapsed {
    pub const fn new(phase: RequestPhase) -> Self {
        Self { phase }
    }

    pub const fn phase(self) -> RequestPhase {
        self.phase
    }
}

/// Copyable authority to create deadlines tied to one exact driver lifetime.
#[derive(Clone, Copy)]
pub struct Source<'d> {
    timer: timer::Timer<'d>,
    pub window: Positive,
}

impl<'d> Source<'d> {
    pub const fn new(timer: timer::Timer<'d>, window: Positive) -> Self {
        Self { timer, window }
    }

    pub fn poll(&self, alarm: &timer::Alarm<'d>, cx: &mut Context<'_, 'd>) -> Poll<()> {
        let wake = cx.completion();
        let now = cx.driver().driver_ref().clock().now();
        alarm.poll_start(Borrow::<Duration>::borrow(&self.window), now, wake)
    }

    pub fn poll_admit<E: From<Elapsed>>(
        &self,
        reserved: Poll<timer::Alarm<'d>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<timer::Alarm<'d, true>, E>> {
        let alarm = ready!(reserved);
        let wake = cx.completion();
        let now = cx.driver().driver_ref().clock().now();
        let pending = alarm.pending_in(self.window.borrow(), now, wake);
        Poll::Ready(pending.ok_or_else(|| Elapsed::new(RequestPhase::Admission).into()))
    }
}

pub trait Start<'d> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted>;
}

impl<'d> Start<'d> for Source<'d> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted> {
        self.timer.try_alarm()
    }
}

impl<'d> Start<'d> for timer::Alarm<'d, true> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted> {
        Ok(self.into())
    }
}
