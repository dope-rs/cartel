pub use crate::common::engine::contend::{LIMITS, MEMORY};
use crate::common::plan;
use cartel_sqlite::{Checkpoint, Journal, OpenOptions, Synchronous, Wal, runtime::Runtime};
use std::path::Path;

pub const COMMANDS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)",
    "INSERT INTO items (id) VALUES (0)",
];

#[cartel_sqlite::database]
mod wal_database {
    const INSERT_ITEM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const COUNT_ITEMS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM items",
        parameters: 0,
        columns: 1,
    };
}
pub use wal_database::Schema as WalDatabase;

pub fn database<'sql>(
    runtime: Runtime,
    path: &Path,
) -> Result<cartel_sqlite::database::Target<'sql>, plan::Error> {
    let mut wal = Wal::new();
    wal.checkpoint(Checkpoint::Manual).retain(Some(1 << 20));
    let mut options = OpenOptions::new();
    options
        .journal(Journal::Wal(wal))
        .synchronous(Synchronous::Normal)
        .mapped_bytes(1 << 20);
    options.open(runtime, path).map_err(plan::Error::Client)
}
