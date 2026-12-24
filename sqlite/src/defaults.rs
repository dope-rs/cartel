use std::time;

/// what `Options::default` gives
pub const OPTIONS: crate::Options = crate::Options {
    access: crate::Access::Create,
    journal_mode: crate::JournalMode::Delete,
    synchronous: crate::Synchronous::Extra,
    mmap_size: crate::Bytes::fixed::<0>(),
    cache_size: crate::Bytes::fixed::<{ 8 << 20 }>(),
};

/// what `Limits::default` gives
pub const LIMITS: crate::Limits = crate::Limits {
    rows: 10_000,
    bytes: 16 << 20,
    hold: time::Duration::from_millis(100),
    busy_timeout: time::Duration::from_secs(5),
};

/// how long a statement runs before others get a turn
pub(crate) const TURN: time::Duration = time::Duration::from_millis(1);

/// the first pause of one who meets a lock, each one after it is twice as long
pub(crate) const PAUSE: time::Duration = time::Duration::from_millis(1);

/// the longest pause
pub(crate) const LONGEST: time::Duration = time::Duration::from_millis(50);

/// the steps of SQLite between two readings of the clock
pub(crate) const STEPS: i32 = 1000;

/// the KiB of its cache that a connection takes in one piece, as much as SQLite gives a whole cache
pub(crate) const PIECE: i32 = 2_000;

/// the bytes of the arguments that SQLite reads where they lie, it copies what is more
pub(crate) const PAD: usize = 16 << 10;
