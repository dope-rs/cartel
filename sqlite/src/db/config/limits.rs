use std::time;

/// how much one statement may take, `Error` names the limit that it met
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// of one answer, a `Stream` has none
    pub rows: u32,
    /// of one answer, for a `Stream` of each row
    pub bytes: u32,
    /// how long a statement may keep the worker without a pause
    pub hold: time::Duration,
    /// how long a statement waits for a lock and for its turn at the connection
    pub busy_timeout: time::Duration,
}

impl Default for Limits {
    fn default() -> Self {
        use crate::defaults::LIMITS;
        LIMITS
    }
}
