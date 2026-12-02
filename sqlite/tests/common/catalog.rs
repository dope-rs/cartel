use crate::common::{self, plan};
use cartel_sqlite::{
    Access, Catalog, Entry, Limits, Memory, OpenOptions, Results, Scan, database, runtime::Runtime,
};
use std::path;

pub struct Malformed;

impl Catalog for Malformed {
    const STATEMENTS: &[Entry] = &[Entry {
        sql: UNICODE_TAIL_COMMANDS[0],
        parameters: 0,
        columns: 0,
    }];
}

pub struct Unauthorized;

impl Catalog for Unauthorized {
    const STATEMENTS: &[Entry] = &[Entry {
        sql: "SAVEPOINT \"__cartel\"",
        parameters: 0,
        columns: 0,
    }];
}

pub const LIMITS: Limits = Limits {
    scan: Scan {
        rows: 4,
        ..common::LIMITS.scan
    },
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 4,
        ..common::MEMORY.results
    },
    ..common::MEMORY
};

pub fn open<'sql>(
    runtime: Runtime,
    path: &path::Path,
) -> Result<database::Target<'sql>, plan::Error> {
    OpenOptions::new()
        .open(runtime, path)
        .map_err(plan::Error::Client)
}

pub fn readonly<'sql>(
    runtime: Runtime,
    path: &path::Path,
) -> Result<database::Target<'sql>, plan::Error> {
    let mut options = OpenOptions::new();
    options.access(Access::Read);
    options.open(runtime, path).map_err(plan::Error::Client)
}

pub const SEED_COMMANDS: &[&str] = &[
    "CREATE TABLE seed (id INTEGER PRIMARY KEY)",
    "INSERT INTO seed (id) VALUES (1)",
];

pub const STAGED_COMMANDS: &[&str] = &[
    "CREATE TABLE staged (value INTEGER NOT NULL); \t\r\n",
    "INSERT INTO staged (value) VALUES (2)",
    "INSERT INTO staged (value) VALUES (3)",
];

pub const BROKEN_COMMANDS: &[&str] = &["CREATE TABLE items (id INTEGER PRIMARY KEY)", "NOT SQL"];

pub const TAIL_COMMANDS: &[&str] = &["SELECT 1; SELECT 2"];
pub const UNICODE_TAIL_COMMANDS: &[&str] = &["SELECT '한'; SELECT 2"];

pub const STABLE_COMMANDS: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY)",
    "INSERT INTO items (id) VALUES (1)",
];

pub const DUPLICATE_COMMANDS: &[&str] =
    &[STABLE_COMMANDS[0], STABLE_COMMANDS[1], STABLE_COMMANDS[1]];

pub const EXPENSIVE_COMMANDS: &[&str] = &[
    "CREATE TABLE bounded (id INTEGER PRIMARY KEY)",
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000000
    ) INSERT INTO bounded SELECT x FROM count",
];

pub const SINGLE_WORK_COMMANDS: &[&str] = &[
    "CREATE TABLE aggregate_work (id INTEGER PRIMARY KEY)",
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000
    ) INSERT INTO aggregate_work SELECT x FROM count",
];

pub const AGGREGATE_WORK_COMMANDS: &[&str] = &[
    SINGLE_WORK_COMMANDS[0],
    SINGLE_WORK_COMMANDS[1],
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000
    ) INSERT INTO aggregate_work SELECT x + 1001 FROM count",
];

pub const SHORT_WORK_COMMANDS: &[&str] =
    &["CREATE TABLE IF NOT EXISTS short_work (id INTEGER PRIMARY KEY)"; 32_768];

pub const OVERSIZED_COMMANDS: &[&str] = &[
    "CREATE TABLE local_install (payload BLOB NOT NULL)",
    "INSERT INTO local_install (payload) VALUES (zeroblob(16777216))",
];

pub const CONTENDED_COMMANDS: &[&str] = &["CREATE TABLE added (id INTEGER PRIMARY KEY)"];

pub const NUL_COMMANDS: &[&str] = &["SELECT\0 1"];
pub const EMPTY_COMMANDS: &[&str] = &["   "];
pub const PARAMETER_COMMANDS: &[&str] = &["CREATE TABLE parameter AS SELECT ?1"];
pub const ROW_COMMANDS: &[&str] = &["SELECT 1"];
pub const FORBIDDEN_COMMANDS: &[&[&str]] = &[&["BEGIN"], &["PRAGMA foreign_keys = OFF"]];

#[cartel_sqlite::database]
mod commands {}
pub use commands::Schema as Commands;

#[cartel_sqlite::database]
mod seed {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM seed",
        parameters: 0,
        columns: 1,
    };
}
pub use seed::Schema as Seed;

#[cartel_sqlite::database]
mod staged {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM staged; \t\r\n",
        parameters: 0,
        columns: 1,
    };
    const SUM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT sum(value) FROM staged",
        parameters: 0,
        columns: 1,
    };
}
pub use staged::Schema as Staged;

#[cartel_sqlite::database]
mod stable {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM items",
        parameters: 0,
        columns: 1,
    };
    const INSERT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const SELECT_ITEM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT id FROM items LIMIT 1",
        parameters: 0,
        columns: 1,
    };
}
pub use stable::Schema as Stable;

#[cartel_sqlite::database]
mod bounded {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM bounded",
        parameters: 0,
        columns: 1,
    };
}
pub use bounded::Schema as Bounded;

#[cartel_sqlite::database]
mod aggregate {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM aggregate_work",
        parameters: 0,
        columns: 1,
    };
}
pub use aggregate::Schema as Aggregate;

#[cartel_sqlite::database]
mod compact {
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM local_install",
        parameters: 0,
        columns: 1,
    };
}
pub use compact::Schema as Compact;
