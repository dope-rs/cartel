use crate::common::{self, plan};
use cartel_sqlite::{
    Limits, Lookaside, Memory, OpenOptions, Parameters, Results, Scan, Table, runtime::Runtime,
};

cartel_sqlite::catalog! {
pub SmokeDatabase;

pub const SQLITE_BYTES: usize = 4 << 20;

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 8,
        bytes: 4 << 10,
    },
    scan: Scan {
        rows: 16,
        ..common::LIMITS.scan
    },
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    sqlite_bytes: SQLITE_BYTES,
    results: Results {
        rows: 16,
        bytes: 64 << 10,
    },
    lookaside: Lookaside::try_new(128, 128).expect("SQLite lookaside"),
    ..common::MEMORY
};

#[derive(Table)]
#[table_name("users")]
pub struct User {
    pub(crate) id: i64,
    pub(crate) name: String,
}

#[query]
pub fn user_by_id(id: i64) -> User {
    User::filter(|u| u.id == id).one()
}

#[query]
pub fn user_names(min_id: i64) -> Vec<String> {
    User::filter(|u| u.id >= min_id).select(|u| u.name).all()
}

#[query]
pub fn maybe_user(id: i64) -> Option<User> {
    User::filter(|u| u.id == id).first()
}

#[query]
pub fn rename(id: i64, name: String) {
    User::filter(|u| u.id == id).update(|u| u.name = name)
}

pub const COMMANDS: &[&str] = &[
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')",
    ];

pub fn database<'sql>(runtime: Runtime) -> Result<cartel_sqlite::database::Target<'sql>, plan::Error> {
    OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)
}
}
