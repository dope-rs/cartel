use std::{borrow::Borrow, pin::Pin, task::Poll};

use dope::core::driver::schedule::clock::timer;
use dope_fiber::context;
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

    pub const fn into_parts(self) -> (timer::Timer<'d>, Positive) {
        (self.timer, self.window)
    }
}

pub trait Start<'d> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted>;
}

impl<'d> Start<'d> for Source<'d> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted> {
        self.into_parts().0.try_alarm()
    }
}

impl<'d> Start<'d> for timer::Alarm<'d, true> {
    fn reserve(self) -> Result<timer::Alarm<'d>, timer::Exhausted> {
        Ok(self.into())
    }
}

pub fn poll<'d>(
    alarm: &timer::Alarm<'d>,
    window: Option<&Positive>,
    mut cx: Pin<&mut context::Context<'_, 'd>>,
) -> Poll<()> {
    let wake = cx.as_ref().completion();
    let now = cx.as_mut().driver().driver_ref().clock().now();
    match window {
        Some(window) => alarm.poll_after(window.borrow(), now, wake),
        None => alarm.poll(now, wake),
    }
}
