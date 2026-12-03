use cartel_sqlite::runtime::{self, Runtime};
use common::catalog::{LIMITS, MEMORY, Stable};
use common::plan;
use dope_test::harness::support::file::Directory;
use std::path::Path;

pub mod common;

#[test]
fn reopen_utf16_journal() -> Result<(), plan::Error> {
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let dir = Directory::try_with(base, "cartel-sqlite-utf16-journal", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary directory");
    let path = dir.path().join("catalog.db");
    // SAFETY: this binary has one test, and the fixture closes and shuts down SQLite.
    unsafe { plan::Plan::<Stable>::initialize(&path, &["PRAGMA encoding='UTF-16le'"], &[]) }
        .expect("UTF-16 fixture");
    // SAFETY: the fixture completed shutdown and no other thread can call SQLite.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let count = plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
        .try_count(Stable::COUNT, |native| native.expect("native runtime"))
        .expect("UTF-16 database opens")?;
    assert_eq!(count, 1);
    Ok(())
}
