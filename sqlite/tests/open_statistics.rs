use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Error, Progress, open};
use common::catalog::{LIMITS, MEMORY, Stable};
use common::plan;
use std::num::NonZero;

pub mod common;

#[test]
fn statistics_exhaust_open() -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-sqlite-open-statistics")?;
    let stats_db = dir.path().join("statistics.db");
    let utf16 = dir.path().join("utf16.db");
    let stats = [
        "ANALYZE",
        "WITH RECURSIVE copies(n) AS (
            VALUES(1) UNION ALL SELECT n + 1 FROM copies WHERE n < 1024
        ) INSERT INTO sqlite_stat1 SELECT 'items', NULL, '1' FROM copies",
    ];
    // SAFETY: this binary has one test, and each fixture closes and shuts down SQLite.
    unsafe {
        plan::Plan::<Stable>::initialize(&stats_db, &[], &stats).expect("statistics fixture");
        plan::Plan::<Stable>::initialize(&utf16, &["PRAGMA encoding='UTF-16le'"], &[])
            .expect("UTF-16 fixture");
    }
    // SAFETY: both fixtures completed shutdown and no other thread can call SQLite.
    // Only Cartel uses installed SQLite; native handles remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    let mut limits = LIMITS;
    limits.work.open.progress = Progress::new(NonZero::<u64>::MIN);
    let result =
        plan::Plan::<Stable>::try_file(runtime, &stats_db, &[], limits, MEMORY)?.try_install()?;
    assert!(matches!(
        result,
        Err(open::RunError::Install(open::Error::Step(
            Error::WorkExhausted
        )))
    ));
    for path in [&stats_db, &utf16] {
        let count = plan::Plan::try_file(runtime, path, &[], LIMITS, MEMORY)?
            .try_count("database reopens", Stable::COUNT)?;
        assert_eq!(count, 1, "{path:?}");
    }
    Ok(())
}
