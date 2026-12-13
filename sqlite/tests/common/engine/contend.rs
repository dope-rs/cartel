use crate::common::{self, catalog::ITEMS_TABLE};
use cartel_sqlite::{Budget, Busy, Command, Connection, Entry, Error, Limits, Transaction, Work};
use dope_fiber::fiber_fn;
use std::{num::NonZero, time::Duration};

pub const WAL_COMMANDS: &[&str] = &[ITEMS_TABLE, "INSERT INTO items (id) VALUES (0)"];
pub const RETURNING_SQL: &str = "INSERT INTO items (id) VALUES (?1) RETURNING id";

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    const INSERT_ITEM: Entry = Entry::new("INSERT INTO items (id) VALUES (?1)", 1, 0);
    const INSERT_RETURNING: Entry = Entry::new(RETURNING_SQL, 1, 1);
    const COUNT_ITEMS: Entry = Entry::new("SELECT count(*) FROM items", 0, 1);
}

#[fiber_fn('d)]
pub(crate) async fn hold_write<'a, 'd>(
    conn: &'a mut Connection<'_, '_, 'd, Db>,
    id: i64,
) -> Result<Transaction<'a, 'd, Db>, Error> {
    let txn = conn.transaction().await?;
    Db::INSERT_ITEM
        .run::<Command, _>(&txn, (), (id, ()))
        .await?;
    Ok(txn)
}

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
