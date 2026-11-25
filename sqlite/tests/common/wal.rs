pub use crate::common::engine::contend::{LIMITS, MEMORY};
use crate::common::plan;
use cartel_sqlite::{Checkpoint, Journal, OpenOptions, Synchronous, Wal, runtime::Runtime};
use std::path::Path;

cartel_sqlite::catalog! {
pub WalDatabase;

pub const COMMANDS: &[&str] = &[
            "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)",
            "INSERT INTO items (id) VALUES (0)",
        ];

statements! {
        INSERT_ITEM(1, 0) = "INSERT INTO items (id) VALUES (?1)",
        COUNT_ITEMS(0, 1) = "SELECT count(*) FROM items",
    }

pub fn database<'sql>(runtime: Runtime, path: &Path) -> Result<cartel_sqlite::database::Target<'sql>, plan::Error> {
        let mut wal = Wal::new();
        wal.checkpoint(Checkpoint::Manual)
            .retain(Some(1 << 20));
        let mut options = OpenOptions::new();
        options
            .journal(Journal::Wal(wal))
            .synchronous(Synchronous::Normal)
            .mapped_bytes(1 << 20);
        options.open(runtime, path).map_err(plan::Error::Client)
    }
}
