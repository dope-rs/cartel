use cartel_sqlite::{
    Budget, Busy, Cache, Limits, Lookaside, Memory, Parameters, Program, Progress, Results, Scan,
    Work,
};
use dope_core::{
    dope_sys::{
        io::reactor::event::{Reclaimed, Report},
        table::token::host,
    },
    driver::retained::flight::Arena,
};
use dope_test::harness::support::file;
use std::{num::NonZero, path::Path, time::Duration};

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 1,
        bytes: 64,
    },
    scan: Scan {
        rows: 8,
        row_bytes: 4 << 10,
    },
    program: Program::new(NonZero::<u32>::MIN.saturating_add(99_999)),
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::<u64>::MIN.saturating_add(99)),
        busy: Busy {
            window: Duration::from_secs(1),
            interval: Duration::from_millis(1),
            retries: NonZero::<u32>::MIN.saturating_add(1_023),
        },
    }),
};

const fn lookaside(slots: NonZero<u16>) -> Lookaside {
    let value = Lookaside::try_new(128, slots.get());
    assert!(value.is_some());
    match value {
        Some(value) => value,
        None => Lookaside::DISABLED,
    }
}

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 8,
        bytes: 4 << 10,
    },
    statement_bytes: 128 << 10,
    cache: Cache {
        main_bytes: 1 << 20,
        temporary_bytes: 1 << 20,
    },
    lookaside: lookaside(NonZero::<u16>::MIN.saturating_add(63)),
};

pub mod catalog;

pub mod database;

pub mod schema;

pub mod engine;

pub mod plan;

pub mod forget;

pub struct Shutdown;

impl Shutdown {
    pub fn try_dir(
        name: &str,
    ) -> Result<file::Directory<impl FnOnce(Result<(), file::Error>)>, plan::Error> {
        file::Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), name, |result| {
            assert!(result.is_ok(), "SQLite fixture cleanup: {result:?}");
        })
        .map_err(plan::Error::Directory)
    }
}

type Reported = <Arena as host::raw::Drain>::Reported;

impl Report for Shutdown {
    type Event = Reported;

    fn report(&mut self, event: Self::Event) {
        assert!(
            matches!(event, Reclaimed::Shutdown),
            "unexpected SQLite reclaim: {event:?}"
        );
    }
}
