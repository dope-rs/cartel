pub mod database;
mod engine;
mod error;
pub mod open;
#[doc(hidden)]
pub mod row;
pub mod runtime;
mod settings;

use conn::app;
use engine::{api, catalogs, conn, retry, sys};
use o3::alloc::array;
use runtime::local;
use settings::{config, limits, memory, options};

type Storage<'d, I> = array::raw::Partition<local::Fields<'d, I>, app::Retired>;

#[doc(hidden)]
pub use api::exec::{All, Collect, Command, First, QueryResult, Statement, Value};
pub use api::{Bind, Query, Source, Static, ToSql};
pub use cartel_core::deadline::RequestPhase;
pub use cartel_core::{sql, sql::Rows};
pub use cartel_gen::sqlite_database;
#[doc(hidden)]
pub use catalogs::Entry;
pub use catalogs::{Catalog, Shape};
pub use conn::app::{Connection, Installed};
pub use conn::{Native, Savepoint, Transaction, TransactionBehavior};
pub use dope_fiber::task::Fiber;
pub use error::Error;
pub use limits::{Budget, Busy, Limits, Parameters, Program, Progress, Scan, Work};
pub use memory::{Cache, Lookaside, Memory, Results};
pub use options::{Access, Checkpoint, Journal, OpenOptions, Synchronous, Wal};
pub use sys::{Action, Binder, Code, Schema};
