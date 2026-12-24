use crate::defaults;
use std::cell;

/// the bytes of the arguments of a run, written before it and read until its end, and which one is bound now
pub struct Pad {
    bytes: Box<[cell::Cell<u8>; defaults::PAD]>,
    used: cell::Cell<usize>,
    pub(super) at: cell::Cell<i32>,
}

impl Default for Pad {
    fn default() -> Self {
        Self {
            bytes: Box::new([const { cell::Cell::new(0) }; defaults::PAD]),
            used: cell::Cell::new(0),
            at: cell::Cell::new(0),
        }
    }
}

impl Pad {
    const OVER: usize = usize::MAX;

    /// a place for the bytes, or none for these and those behind them
    pub(super) fn keep(&self, bytes: &[u8]) -> Option<*const u8> {
        let used = self.used.get();
        let room = self
            .bytes
            .get(used..)
            .and_then(|rest| rest.get(..bytes.len()));
        let Some(room) = room else {
            self.used.set(Self::OVER);
            return None;
        };
        for (to, from) in room.iter().zip(bytes) {
            to.set(*from);
        }
        self.used.set(used + bytes.len());
        Some(room.as_ptr().cast())
    }

    /// SQLite had to make copies
    pub(crate) fn is_over(&self) -> bool {
        self.used.get() == Self::OVER
    }

    pub(crate) fn clean(&self) {
        self.used.set(0);
    }
}
