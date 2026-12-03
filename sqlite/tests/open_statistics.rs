use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Error, Progress, open};
use common::catalog::{LIMITS, MEMORY, Stable};
use common::plan;
use dope_test::harness::support::file::Directory;
use std::{num::NonZero, path::Path};

pub mod common;

#[test]
fn statistics_exhaust_open() -> Result<(), plan::Error> {
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let dir = Directory::try_with(base, "cartel-sqlite-open-statistics", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary directory");
    let path = dir.path().join("catalog.db");
    let stats = [
        "ANALYZE",
        "WITH RECURSIVE copies(n) AS (
            VALUES(1) UNION ALL SELECT n + 1 FROM copies WHERE n < 1024
        ) INSERT INTO sqlite_stat1 SELECT 'items', NULL, '1' FROM copies",
    ];
    // SAFETY: this binary has one test, and the fixture closes and shuts down SQLite.
    unsafe { plan::Plan::<Stable>::initialize(&path, &[], &stats) }.expect("statistics fixture");
    // SAFETY: the fixture completed shutdown and no other thread can call SQLite.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let mut limits = LIMITS;
    limits.work.open.progress = Progress::new(NonZero::<u64>::MIN);
    let result = plan::Plan::<Stable>::try_file(runtime, &path, limits, MEMORY)?
        .try_install(|native| native.expect("native runtime"));
    assert!(matches!(
        result,
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::WorkExhausted)
        )))
    ));
    let count = plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
        .try_count(Stable::COUNT, |native| native.expect("native runtime"))
        .expect("statistics database reopens")?;
    assert_eq!(count, 1);
    Ok(())
}
