use cartel_core::deadline;
use dope::core::driver::schedule::clock::{self, timer};

pub enum Due<'d> {
    Fresh,
    Armed(clock::Deadline<'d>),
    Elapsed,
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
