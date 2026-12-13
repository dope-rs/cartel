use crate::{config, sys};
use dope_core::driver::{
    schedule::clock::{self, timer},
    schedule::ready::wake,
};
use std::{cell, mem, task};

pub(crate) struct Retry<'d> {
    alarm: Option<timer::Alarm<'d>>,
    state: cell::Cell<State<'d>>,
}

#[derive(Clone, Copy)]
enum State<'d> {
    Idle,
    Ready(Budget<'d>),
    PendingYield(Budget<'d>),
    PendingSleep(Budget<'d>),
}

#[derive(Clone, Copy)]
struct Budget<'d> {
    deadline: clock::Deadline<'d>,
    fault: sys::Fault,
    remaining: u32,
}

impl<'d> Retry<'d> {
    pub(crate) const fn yielding() -> Self {
        Self {
            alarm: None,
            state: cell::Cell::new(State::Idle),
        }
    }

    pub(crate) const fn timed(alarm: timer::Alarm<'d>) -> Self {
        Self {
            alarm: Some(alarm),
            state: cell::Cell::new(State::Idle),
        }
    }

    pub(crate) fn defer(
        &self,
        limits: &config::Contention,
        now: clock::Moment<'d>,
        fault: sys::Fault,
        wake: wake::Address<'d>,
    ) -> Result<(), crate::Error> {
        let mut budget = match self.state.get() {
            State::Idle => Budget {
                deadline: now.clamp_add(limits.window),
                fault,
                remaining: limits.retries.get(),
            },
            State::Ready(budget) | State::PendingYield(budget) | State::PendingSleep(budget) => {
                Budget { fault, ..budget }
            }
        };
        let Some(left) = budget.remaining.checked_sub(1) else {
            return Err(fault.busy());
        };
        budget.remaining = left;
        if budget.deadline.is_due(now) {
            return Err(fault.timeout());
        }
        if let Some(alarm) = &self.alarm
            && let config::Delay::Sleep(interval) = limits.delay()
        {
            let wake_at = now.clamp_add(interval).min(budget.deadline);
            alarm.arm(wake_at, wake);
            self.state.set(State::PendingSleep(budget));
        } else {
            self.state.set(State::PendingYield(budget));
            wake.wake();
        }
        Ok(())
    }

    pub(crate) fn is_pending(&self) -> bool {
        matches!(
            self.state.get(),
            State::PendingYield(_) | State::PendingSleep(_)
        )
    }

    pub(crate) fn poll(
        &self,
        now: clock::Moment<'d>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), crate::Error>> {
        let (budget, alarm) = match self.state.get() {
            State::PendingYield(budget) => (budget, None),
            State::PendingSleep(budget) => (budget, self.alarm.as_ref()),
            State::Idle | State::Ready(_) => return task::Poll::Ready(Ok(())),
        };
        if budget.deadline.is_due(now) {
            if let Some(alarm) = alarm {
                alarm.clear();
            }
            self.state.set(State::Idle);
            return task::Poll::Ready(Err(budget.fault.timeout()));
        }
        if let Some(alarm) = alarm
            && alarm.poll(now, wake).is_pending()
        {
            return task::Poll::Pending;
        }
        self.state.set(State::Ready(budget));
        task::Poll::Ready(Ok(()))
    }

    pub(crate) fn finish(&self) {
        if matches!(self.state.get(), State::PendingSleep(_))
            && let Some(alarm) = &self.alarm
        {
            alarm.clear();
        }
        self.state.set(State::Idle);
    }
}

const _: () = {
    assert!(mem::size_of::<Option<timer::Alarm<'_>>>() == mem::size_of::<timer::Alarm<'_>>());
    assert!(
        mem::size_of::<State<'_>>() <= mem::size_of::<Budget<'_>>() + mem::align_of::<Budget<'_>>()
    );
    assert!(
        mem::size_of::<Retry<'_>>()
            == mem::size_of::<timer::Alarm<'_>>() + mem::size_of::<State<'_>>()
    );
    assert!(mem::align_of::<Retry<'_>>() == mem::align_of::<timer::Alarm<'_>>());
};
