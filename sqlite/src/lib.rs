//! SQLite for the services of dope: one connection a worker, and queries that the program judges at its start
//!
//! ```no_run
//! #[derive(sqlite::Table)]
//! struct Item {
//!     id: i64,
//!     key: i64,
//! }
//!
//! const CREATE: &[&str] = &["CREATE TABLE items (id INTEGER PRIMARY KEY, key INTEGER NOT NULL)"];
//!
//! #[sqlite::queries(user_version = 1, migrations = &[(0, CREATE)])]
//! impl Item {
//!     fn insert(item: &Item) {
//!         Self::insert(item)
//!     }
//!
//!     fn lookup(key: i64) -> Option<i64> {
//!         Self::select(|item| item.id).filter(|item| item.key == key)
//!     }
//! }
//!
//! struct Shop;
//!
//! #[dope_fiber::service]
//! impl Shop {
//!     async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
//!         Item::insert(&Item { id: 1, key: 7 }).run(db).await?;
//!         assert_eq!(Item::lookup(7).run(db).await?, Some(1));
//!         Ok(())
//!     }
//! }
//!
//! fn main() -> Result<(), dope_fiber::Exit> {
//!     let file = std::path::PathBuf::from("items.db");
//!     sqlite::Config::from(file).run(Shop)??;
//!     Ok(())
//! }
//! ```
//!
//! # Memory
//!
//! When the first opening finds one thread, SQLite counts no memory in this process: its heap limits do nothing there.
//!
//! # Cache
//!
//! Each connection of such a process takes the first 2 MB of its cache at once.

mod conn;
mod db;
pub mod defaults;
mod error;
pub mod expr;
pub mod row;
mod stmt;
pub mod value;

pub use cartel_core::{Exec, Holds, Query, Refusal, Refusals, Source, sql};
pub use cartel_gen::{Fields as Columns, Relation as Table, sql as queries, store as catalog};
pub use conn::{
    class::Class,
    report::{Action, Report},
    sealed::{
        field::Field,
        slot::{Bound, Slot},
    },
};
pub use db::{
    begin::{Begin, Deferred, Exclusive, Immediate},
    config::{
        Config,
        bytes::Bytes,
        limits::Limits,
        options::{Access, JournalMode, Options, Synchronous},
        schema::Schema,
    },
    database::Database,
    run::{rows::Rows, stream::Stream},
    savepoint::Savepoint,
    staged::Staged,
    transaction::Transaction,
};
pub use error::Error;
#[doc(hidden)]
pub use o3;
pub use stmt::{Stmt, answer::Answer, args::Args, catalog::Catalog, statics::Static};
