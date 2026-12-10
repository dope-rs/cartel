use crate::sys;
use std::{cell, mem};

/// Retains independently owned native and terminal cleanup failures in their delivery order.
pub(in crate::engine) struct Health {
    mode: cell::Cell<Mode>,
    native: cell::Cell<Option<crate::Error>>,
    cleanup: cell::Cell<Option<crate::Error>>,
}

#[derive(Clone, Copy)]
enum Mode {
    Healthy,
    Recoverable,
    NativeFirst,
    CleanupFirst,
}

impl Health {
    pub(super) const fn new() -> Self {
        Self {
            mode: cell::Cell::new(Mode::Healthy),
            native: cell::Cell::new(None),
            cleanup: cell::Cell::new(None),
        }
    }

    pub(in crate::engine::api) fn check(&self) -> Result<(), crate::Error> {
        match self.mode.get() {
            Mode::Healthy => Ok(()),
            Mode::Recoverable => {
                self.mode.set(Mode::Healthy);
                match self.native.take() {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            }
            Mode::NativeFirst => self.failed(&self.native, &self.cleanup),
            Mode::CleanupFirst => self.failed(&self.cleanup, &self.native),
        }
    }

    /// The consumed call guard owns this vacant slot until its reset has completed.
    pub(in crate::engine) fn defer(&self, error: crate::Error) {
        self.native.set(Some(error));
        self.mode.set(Mode::Recoverable);
    }

    /// A consumed native error receipt belongs to the sole unre-wound statement.
    /// Fully reset statements cannot issue another receipt for a deferred reset.
    pub(in crate::engine) fn finalized(&self, error: sys::Finalized) {
        self.native.set(Some(error.into_error()));
        match self.mode.get() {
            Mode::Healthy | Mode::Recoverable => self.mode.set(Mode::NativeFirst),
            Mode::NativeFirst | Mode::CleanupFirst => {}
        }
    }

    pub(in crate::engine) fn fail(&self) {
        match self.mode.get() {
            Mode::Healthy => self.mode.set(Mode::CleanupFirst),
            Mode::Recoverable => self.mode.set(Mode::NativeFirst),
            Mode::NativeFirst | Mode::CleanupFirst => {}
        }
    }

    /// Only the consumed terminal cleanup receipt can publish this failure.
    pub(in crate::engine) fn cleanup(&self, error: crate::Error) {
        self.cleanup.set(Some(error));
    }

    pub(crate) fn complete(&self, output: &mut crate::open::Completion) {
        let (first, second) = match self.mode.replace(Mode::NativeFirst) {
            Mode::Healthy => return,
            Mode::Recoverable | Mode::NativeFirst => (&self.native, &self.cleanup),
            Mode::CleanupFirst => (&self.cleanup, &self.native),
        };
        let errors = match first.take() {
            Some(first) => (first, second.take()),
            None => match second.take() {
                Some(only) => (only, None),
                None => return,
            },
        };
        match &mut output.failure {
            Some(crate::open::Failure::Interrupted { cleanup, .. }) => *cleanup = Some(errors),
            slot => *slot = Some(crate::open::Failure::Cleanup(errors.0, errors.1)),
        }
    }

    fn failed(
        &self,
        first: &cell::Cell<Option<crate::Error>>,
        second: &cell::Cell<Option<crate::Error>>,
    ) -> Result<(), crate::Error> {
        Err(first
            .take()
            .or_else(|| second.take())
            .unwrap_or(crate::Error::ConnectionPoisoned))
    }
}

const _: () = assert!(mem::size_of::<Health>() == 7 * mem::size_of::<usize>());
