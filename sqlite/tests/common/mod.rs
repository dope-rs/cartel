use cartel_sqlite::{
    Budget, Busy, Cache, Limits, Lookaside, Memory, Parameters, Program, Progress, Results, Scan,
    Work,
};
use dope_core::io;
use std::{num::NonZero, time::Duration};

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 1,
        bytes: 64,
    },
    scan: Scan {
        rows: 8,
        row_bytes: 4 << 10,
    },
    savepoints: 16,
    program: Program::new(NonZero::new(100_000).expect("SQLite program")),
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::new(100).expect("SQLite progress")),
        busy: Busy {
            window: Duration::from_secs(1),
            interval: Duration::from_millis(1),
            retries: NonZero::<u32>::MIN.saturating_add(1_023),
        },
    }),
};

pub const MEMORY: Memory = Memory {
    sqlite_bytes: 4 << 20,
    results: Results {
        rows: 8,
        bytes: 4 << 10,
    },
    statement_bytes: 128 << 10,
    cache: Cache {
        main_bytes: 1 << 20,
        temporary_bytes: 1 << 20,
    },
    lookaside: Lookaside::try_new(128, 64).expect("SQLite lookaside"),
};

pub mod catalog;

pub mod database;

pub mod query;

pub mod schema;

pub mod engine;

pub mod wal;

pub mod plan;

pub mod forget;

pub struct AssertReclaimed;

impl io::Report for AssertReclaimed {
    fn report(&mut self, event: io::Reclaimed) {
        assert!(
            matches!(event, io::Reclaimed::Shutdown),
            "unexpected SQLite reclaim: {event:?}"
        );
    }
}
