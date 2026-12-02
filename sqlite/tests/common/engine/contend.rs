use crate::common;
pub use crate::common::MEMORY;
use cartel_sqlite::{Budget, Busy, Limits, Work};
use std::{num::NonZero, time::Duration};

pub const COMMANDS: &[&str] = &["CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)"];

#[cartel_sqlite::database]
mod contention_database {
    const INSERT_ITEM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const INSERT_RETURNING: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1) RETURNING id",
        parameters: 1,
        columns: 1,
    };
    const COUNT_ITEMS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM items",
        parameters: 0,
        columns: 1,
    };
}
pub use contention_database::Schema as ContentionDatabase;

pub const LIMITS: Limits = Limits {
    work: Work::uniform(Budget {
        busy: Busy {
            window: Duration::from_secs(2),
            retries: NonZero::<u32>::MIN.saturating_add(4_095),
            ..common::LIMITS.work.call.busy
        },
        ..common::LIMITS.work.call
    }),
    ..common::LIMITS
};
