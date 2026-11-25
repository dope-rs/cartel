pub use crate::common::{LIMITS, MEMORY};

cartel_sqlite::catalog! {
pub LayoutDatabase;

pub const COMMAND_WORDS: usize = 16;

pub const PLAIN_WORDS: usize = 16;

pub const ARENA_WORDS: usize = 20;

pub const COLLECT_WORDS: usize = 20;

pub const SCAN_WORDS: usize = 20;

pub const CAPABILITY_WORDS: usize = 3;

pub const SAVEPOINT_WORDS: usize = 4;

pub const BEGIN_WORDS: usize = 11;

pub const TRANSITION_WORDS: usize = 13;

pub const COMMANDS: &[&str] = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY)",
        "INSERT INTO items (id) VALUES (1)",
    ];

statements! {
    INSERT_ITEM(1, 0) = "INSERT INTO items (id) VALUES (?1)",
    SELECT_ITEM(0, 1) = "SELECT id FROM items LIMIT 1",
    SELECT_TEXT(0, 1) = "SELECT 'value'",
    SELECT_PAIR(0, 2) = "SELECT 7, 'value'",
}

}
