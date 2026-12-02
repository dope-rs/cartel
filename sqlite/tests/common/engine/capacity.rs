use crate::common::{self, plan};
use cartel_sqlite::{
    Budget, Busy, Limits, Memory, OpenOptions, Parameters, Program, Progress, Results, Scan, Work,
    runtime::Runtime,
};
use std::{num::NonZero, time::Duration};

pub const COMMANDS: &[&str] =
    &["CREATE TABLE entries (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"];

#[cartel_sqlite::database]
mod capacity_database {
    const INSERT_ENTRY: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO entries (id, name) VALUES (?1, ?2)",
        parameters: 2,
        columns: 0,
    };
    const RECURSIVE_SUM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "WITH RECURSIVE count(x) AS (\
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000000\
        ) SELECT sum(x) FROM count",
        parameters: 0,
        columns: 1,
    };
    const EXACT_ROW: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT 7, 'abc'",
        parameters: 0,
        columns: 2,
    };
    const WIDE_INTEGER: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT 2147483648",
        parameters: 0,
        columns: 1,
    };
    const ALL_COLUMNS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT * FROM entries",
        parameters: 0,
        columns: 2,
    };
    const ADD_COLUMN: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "ALTER TABLE entries ADD COLUMN extra INTEGER",
        parameters: 0,
        columns: 0,
    };
}
pub use capacity_database::Schema as CapacityDatabase;

pub fn try_settings(
    params: usize,
    scan: usize,
    row_size: usize,
    rows: usize,
    bytes: usize,
    quanta: u64,
) -> Result<(Limits, Memory), plan::Error> {
    let mut work = Work::uniform(Budget {
        progress: Progress::new(NonZero::new(quanta).ok_or(plan::Error::Progress)?),
        busy: Busy {
            window: Duration::from_millis(1),
            interval: Duration::from_millis(1),
            retries: NonZero::<u32>::MIN,
        },
    });
    // The varying quota targets calls and cleanup, after this fixed catalog opens.
    work.open.progress = common::LIMITS.work.open.progress;
    Ok((
        Limits {
            parameters: Parameters {
                items: 8,
                bytes: params,
            },
            scan: Scan {
                rows: scan,
                row_bytes: row_size,
            },
            program: const { Program::new(NonZero::new(1_000_000).expect("SQLite program")) },
            work,
            ..common::LIMITS
        },
        Memory {
            results: Results { rows, bytes },
            ..common::MEMORY
        },
    ))
}

pub fn open<'sql>(runtime: Runtime) -> Result<cartel_sqlite::database::Target<'sql>, plan::Error> {
    OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)
}

#[cartel_sqlite::database]
mod native_params {
    const VALUE: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT ?1",
        parameters: usize::MAX,
        columns: 1,
    };
}
pub use native_params::Schema as NativeParams;

#[derive(Clone, Copy)]
#[repr(align(128))]
pub struct Aligned(pub i64);

// SAFETY: this row consumes exactly one integer and retains no input borrow.
unsafe impl cartel_sqlite::row::raw::Decode for Aligned {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = Self;

    fn borrow<'row>(
        row: &mut cartel_sqlite::row::raw::Reader<'row>,
    ) -> Result<Self, cartel_sqlite::Error> {
        <i64 as cartel_sqlite::row::raw::Decode>::borrow(row).map(Self)
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self,
        _: &mut cartel_sqlite::row::raw::Retainer<'arena, T>,
    ) -> Result<Self, cartel_sqlite::Error> {
        Ok(value)
    }
}
