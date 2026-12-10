use crate::common;
use cartel_sqlite::{Entry, Limits, Memory, Parameters, Results, Scan};
use std::num::NonZero;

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

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Relations;
    const INSERT_PARENT: Entry = Entry::new("INSERT INTO parents (id) VALUES (?1)", 1, 0);
    const INSERT_CHILD: Entry = Entry::new("INSERT INTO children (id, parent) VALUES (?1, ?2)", 2, 0);
    const COUNT_CHILDREN: Entry = Entry::new("SELECT count(*) FROM children", 0, 1);
}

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
    lookaside: common::lookaside(NonZero::<u16>::MIN.saturating_add(31)),
    ..common::MEMORY
};
