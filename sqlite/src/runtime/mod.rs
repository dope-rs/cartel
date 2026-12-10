use crate::{OpenOptions, database};
use dope_core::driver::schedule::clock::timer;
use o3::alloc::{self, array};
use std::{mem, path};

mod layout;
pub mod local;
pub mod raw;

pub use layout::Layout;

type Memory = array::raw::Block<mem::MaybeUninit<raw::Unit>, usize>;

/// Proof that process-wide SQLite configuration is installed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Runtime(());

impl Runtime {
    pub fn memory<'sql>(self) -> database::Target<'sql> {
        database::Target::new(self, database::Location::Memory, OpenOptions::new())
    }

    pub fn open<'sql, I: crate::Catalog>(
        self,
        path: impl AsRef<path::Path>,
        limits: crate::Limits,
        memory: crate::Memory,
    ) -> Result<Layout<'sql, I>, database::Error> {
        OpenOptions::new()
            .open(self, path)
            .map_err(database::Error::Target)?
            .plan(limits, memory)
    }

    /// Installs private native caches with a 20-page initial batch before workers start.
    /// Requires writable static data and no statement logging or statement virtual table.
    /// Build with `LIBSQLITE3_FLAGS=-USQLITE_ENABLE_MEMORY_MANAGEMENT -DSQLITE_DISABLE_PAGECACHE_OVERFLOW_STATS`.
    pub fn install(permit: raw::Permit) -> Result<Self, Error> {
        permit.initialize()?;
        Ok(Self(()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// The native build shares one page-cache group and its mutex between connections.
    GlobalCache,
    /// The native build locks global page-cache statistics on every page allocation.
    CacheStats,
    /// The native statement virtual table measures memory after execution.
    StatementVtab,
    /// The native build emulates writable static data with fallible initialization.
    WritableStatic,
    /// The native SQL log can expand borrowed bindings during statement cleanup.
    StatementLog,
    Threading(crate::Code),
    Initialization(crate::Code),
    StatementSqlBytes {
        actual: usize,
    },
    CapacityOverflow,
    Allocation(alloc::Error),
    TimerCapacity(timer::Exhausted),
}

const _: () = assert!(mem::size_of::<Runtime>() == 0);
