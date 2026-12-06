use crate::limits;
use std::{cell, mem, ops::ControlFlow};

pub(in crate::engine) struct Meter {
    primary: cell::Cell<u64>,
    mode: cell::Cell<Mode>,
    permission: cell::Cell<bool>,
}

pub(in crate::engine::api) struct Grant<'meter>(&'meter cell::Cell<bool>);

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum Mode {
    Idle = 0,
    Primary = 2,
    Cleanup = 3,
}

impl Meter {
    pub(super) const fn new() -> Self {
        Self {
            primary: cell::Cell::new(0),
            mode: cell::Cell::new(Mode::Idle),
            permission: cell::Cell::new(false),
        }
    }

    pub(in crate::engine) fn reset(&self) {
        self.mode.set(Mode::Idle);
        self.permission.set(false);
    }

    pub(super) fn begin_call(&self, primary: limits::Progress) -> Result<(), crate::Error> {
        self.begin(Mode::Primary, primary)
    }

    pub(super) fn cleanup(&self, quota: limits::Progress) -> Result<(), crate::Error> {
        match self.mode.get() {
            Mode::Cleanup => Ok(()),
            Mode::Idle => self.begin(Mode::Cleanup, quota),
            Mode::Primary => Err(crate::Error::ReentrantQuery),
        }
    }

    pub(in crate::engine) fn tick(&self) -> ControlFlow<()> {
        match self.mode.get() {
            Mode::Idle => return ControlFlow::Continue(()),
            Mode::Primary | Mode::Cleanup => {}
        }
        let left = self.primary.get();
        if left == 0 {
            return ControlFlow::Break(());
        }
        let left = left - 1;
        self.primary.set(left);
        if left == 0 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(in crate::engine) fn finish(&self) {
        self.mode.set(Mode::Idle);
    }

    pub(in crate::engine::api) fn grant(&self) -> Grant<'_> {
        self.permission.set(true);
        Grant(&self.permission)
    }

    pub(in crate::engine) fn is_denied(&self) -> bool {
        !self.permission.get()
    }

    pub(in crate::engine) fn has_budget(&self) -> bool {
        self.primary.get() != 0
    }

    fn begin(&self, mode: Mode, primary: limits::Progress) -> Result<(), crate::Error> {
        if self.mode.get() != Mode::Idle {
            return Err(crate::Error::ReentrantQuery);
        }
        self.primary.set(primary.get());
        self.mode.set(mode);
        Ok(())
    }
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

const _: () = assert!(mem::size_of::<Meter>() <= 3 * mem::size_of::<u64>());
