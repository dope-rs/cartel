use crate::common;
use cartel_sqlite::{
    Budget, Cache, Limits, Memory, Parameters, Program, Progress, Results, Scan, Work,
};
use std::num::NonZero;

pub const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 64,
        bytes: 1 << 20,
    },
    scan: Scan {
        rows: 1_024,
        row_bytes: 1 << 20,
    },
    program: Program::new(NonZero::<u32>::MIN.saturating_add(999_999)),
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::<u64>::MIN.saturating_add(9_999)),
        ..common::LIMITS.work.call
    }),
};

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 1_024,
        bytes: 16 << 20,
    },
    statement_bytes: 2 << 20,
    cache: Cache {
        main_bytes: 8 << 20,
        temporary_bytes: 8 << 20,
    },
    lookaside: common::lookaside(NonZero::<u16>::MIN.saturating_add(255)),
};
