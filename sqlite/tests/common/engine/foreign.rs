use crate::common;
use cartel_sqlite::{Limits, Lookaside, Memory, Parameters, Results, Scan};

pub const RELATIONS_COMMANDS: &[&str] = &[
    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
    "CREATE TABLE children (
                id INTEGER PRIMARY KEY,
                parent INTEGER NOT NULL REFERENCES parents(id)
            )",
];

pub const BROKEN_COMMANDS: &[&str] = &[
    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
    "CREATE TABLE children (
                id INTEGER PRIMARY KEY,
                parent INTEGER NOT NULL REFERENCES parents(id)
                    DEFERRABLE INITIALLY DEFERRED
            )",
    "INSERT INTO children (id, parent) VALUES (1, 7)",
];

#[cartel_sqlite::database]
mod relations {
    const INSERT_PARENT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO parents (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const INSERT_CHILD: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO children (id, parent) VALUES (?1, ?2)",
        parameters: 2,
        columns: 0,
    };
    const COUNT_CHILDREN: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM children",
        parameters: 0,
        columns: 1,
    };
}
pub use relations::Schema as Relations;

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 2,
        ..common::LIMITS.parameters
    },
    scan: Scan {
        rows: 2,
        row_bytes: 128,
    },
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 2,
        bytes: 128,
    },
    statement_bytes: 64 << 10,
    lookaside: Lookaside::try_new(128, 32).expect("SQLite lookaside"),
    ..common::MEMORY
};
