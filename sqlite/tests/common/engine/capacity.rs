use crate::common;
use cartel_sqlite::{
    Budget, Busy, Limits, Memory, Parameters, Program, Progress, Results, Scan, Work, row,
};
use std::{num::NonZero, time::Duration};

pub const COMMANDS: &[&str] =
    &["CREATE TABLE entries (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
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

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 8,
        bytes: 4 << 10,
    },
    scan: Scan {
        rows: 2,
        row_bytes: 1 << 10,
    },
    program: Program::new(NonZero::<u32>::MIN.saturating_add(999_999)),
    work: {
        let mut work = Work::uniform(Budget {
            progress: Progress::new(NonZero::<u64>::MIN.saturating_add(99)),
            busy: Busy {
                window: Duration::from_millis(1),
                interval: Duration::from_millis(1),
                retries: NonZero::<u32>::MIN,
            },
        });
        work.open.progress = common::LIMITS.work.open.progress;
        work
    },
};

pub const MEMORY: Option<Memory> = match common::MEMORY {
    Some(base) => Some(Memory {
        results: Results {
            rows: 2,
            bytes: 4 << 10,
        },
        ..base
    }),
    None => None,
};

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Native;
    const VALUE: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT ?1",
        parameters: usize::MAX,
        columns: 1,
    };
}

#[derive(Clone, Copy)]
#[repr(align(128))]
pub struct Aligned(pub i64);

// SAFETY: this row consumes exactly one integer and retains no input borrow.
unsafe impl row::raw::Decode for Aligned {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = Self;

    fn borrow<'row>(row: &mut row::raw::Reader<'row>) -> Result<Self, cartel_sqlite::Error> {
        <i64 as row::raw::Decode>::borrow(row).map(Self)
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self,
        _: &mut row::raw::Retainer<'arena, T>,
    ) -> Result<Self, cartel_sqlite::Error> {
        Ok(value)
    }
}
