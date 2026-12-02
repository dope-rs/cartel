use crate::common::{self, plan};
use cartel_sqlite::{
    Budget, Busy, Cache, Limits, Lookaside, Memory, OpenOptions, Progress, Results, Scan, Work,
    runtime::Runtime,
};
use std::{num::NonZero, time::Duration};

pub const COMMANDS: &[&str] = &["CREATE TABLE payloads (data BLOB NOT NULL)"];

#[cartel_sqlite::database]
mod heap_database {
    const INSERT_SMALL: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO payloads(data) VALUES(X'00')",
        parameters: 0,
        columns: 0,
    };
    const MATERIALIZE: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT zeroblob(262143 + length(data)) FROM payloads LIMIT 1",
        parameters: 0,
        columns: 1,
    };
    const LOCAL_BLOB: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT zeroblob(262143 + changes())",
        parameters: 0,
        columns: 1,
    };
    const GROW: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "WITH RECURSIVE count(value) AS (\
        VALUES(1) UNION ALL SELECT value+1 FROM count WHERE value < ?1\
        ) SELECT length(group_concat(printf('%01024d', value))) FROM count",
        parameters: 1,
        columns: 1,
    };
    const CHECK: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT 1",
        parameters: 0,
        columns: 1,
    };
}
pub use heap_database::Schema as HeapDatabase;

pub const SQLITE_BYTES: usize = 512 << 10;

pub const LIMITS: Limits = Limits {
    scan: Scan {
        rows: 1,
        row_bytes: 128 << 10,
    },
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::new(1_000).expect("SQLite progress")),
        busy: Busy {
            window: Duration::from_millis(10),
            retries: NonZero::<u32>::MIN.saturating_add(7),
            ..common::LIMITS.work.call.busy
        },
    }),
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    sqlite_bytes: SQLITE_BYTES,
    results: Results {
        rows: 1,
        bytes: 128 << 10,
    },
    statement_bytes: 64 << 10,
    cache: Cache {
        main_bytes: 1 << 10,
        temporary_bytes: 1 << 10,
    },
    lookaside: Lookaside::try_new(128, 32).expect("SQLite lookaside"),
};

pub fn open<'sql>(runtime: Runtime) -> Result<cartel_sqlite::database::Target<'sql>, plan::Error> {
    OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)
}
