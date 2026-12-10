use crate::common;
use cartel_sqlite::{
    Budget, Busy, Entry, Limits, Memory, Parameters, Program, Progress, Results, Scan, Work, row,
};
use std::{num::NonZero, time::Duration};

pub const COMMANDS: &[&str] =
    &["CREATE TABLE entries (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    const INSERT_ENTRY: Entry = Entry::new("INSERT INTO entries (id, name) VALUES (?1, ?2)", 2, 0);
    const RECURSIVE_SUM: Entry = Entry::new(
        "WITH RECURSIVE count(x) AS (\
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000000\
        ) SELECT sum(x) FROM count",
        0,
        1,
    );
    const EXACT_ROW: Entry = Entry::new("SELECT 7, 'abc'", 0, 2);
    const ALL_COLUMNS: Entry = Entry::new("SELECT * FROM entries", 0, 2);
    const SHORTEN_NAMES: Entry = Entry::new("UPDATE entries SET name=substr(name,1,1)", 0, 0);
    const ADD_COLUMN: Entry = Entry::new("ALTER TABLE entries ADD COLUMN extra INTEGER", 0, 0);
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

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 2,
        bytes: 4 << 10,
    },
    ..common::MEMORY
};

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Native;
    const VALUE: Entry = Entry::new("SELECT ?1", usize::MAX, 1);
}

#[derive(Clone, Copy)]
#[repr(align(128))]
pub struct Aligned(pub i64);

// SAFETY: this row consumes exactly one integer and retains no input borrow.
unsafe impl row::raw::Scalar for Aligned {
    type Description = i64;
    fn read(row: &mut row::raw::Reader<'_>) -> Result<Self, cartel_sqlite::Error> {
        <i64 as row::raw::Decode>::borrow(row).map(Self)
    }
}

#[derive(Clone, Copy)]
pub struct CountedEntry;

// SAFETY: the tuple decoder consumes the full entry and this marker retains no data.
unsafe impl row::raw::Scalar for CountedEntry {
    type Description = (i64, String);
    const N_COLS: usize = <Self::Description as row::raw::Decode>::N_COLS;
    fn read(row: &mut row::raw::Reader<'_>) -> Result<Self, cartel_sqlite::Error> {
        <Self::Description as row::raw::Decode>::borrow(row).map(|_| Self)
    }
}
