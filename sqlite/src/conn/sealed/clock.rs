use std::{cell, time};

/// how long the statement that runs has kept the worker
pub(crate) struct Clock {
    hold: cell::Cell<time::Duration>,
    start: cell::Cell<time::Instant>,
    late: cell::Cell<bool>,
    over: cell::Cell<bool>,
}

impl Clock {
    pub(super) fn new() -> Self {
        Self {
            hold: cell::Cell::new(time::Duration::MAX),
            start: cell::Cell::new(time::Instant::now()),
            late: cell::Cell::new(false),
            over: cell::Cell::new(false),
        }
    }

    pub(crate) fn settle(&self, hold: time::Duration) {
        self.hold.set(hold);
    }

    pub(crate) fn begin(&self) {
        self.start.set(time::Instant::now());
        self.late.set(false);
        self.over.set(false);
    }

    pub(crate) fn is_late(&self) -> bool {
        self.late.get()
    }

    /// two readings in a row: one alone may be a pause of the machine
    pub(super) fn is_over(&self) -> bool {
        use crate::defaults::TURN;
        let held = self.start.get().elapsed();
        self.late.set(held >= TURN);
        held >= self.hold.get() && self.over.replace(true)
    }
}
