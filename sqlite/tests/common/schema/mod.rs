use crate::common::database::{COMMANDS, IntegrationDatabase};
use crate::common::{self, plan};
use cartel_sqlite::{
    Budget, Cache, Limits, Lookaside, Memory, OpenOptions, Parameters, Program, Progress, Results,
    Scan, Work, database, runtime::Runtime,
};
use std::num::NonZero;

pub fn plan(runtime: Runtime) -> Result<plan::Plan<'static, IntegrationDatabase>, plan::Error> {
    plan::Plan::try_new(open(runtime)?, LIMITS, MEMORY)
}

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 64,
        bytes: 1 << 20,
    },
    scan: Scan {
        rows: 1_024,
        row_bytes: 1 << 20,
    },
    program: Program::new(NonZero::new(1_000_000).expect("SQLite program")),
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::new(10_000).expect("SQLite progress")),
        ..common::LIMITS.work.call
    }),
};

pub const MEMORY: Memory = Memory {
    sqlite_bytes: 32 << 20,
    results: Results {
        rows: 1_024,
        bytes: 16 << 20,
    },
    statement_bytes: 2 << 20,
    cache: Cache {
        main_bytes: 8 << 20,
        temporary_bytes: 8 << 20,
    },
    lookaside: Lookaside::try_new(128, 256).expect("SQLite lookaside"),
};

pub fn open<'sql>(runtime: Runtime) -> Result<database::Target<'sql>, plan::Error> {
    OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)
}
