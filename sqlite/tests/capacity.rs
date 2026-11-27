use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Error, OpenOptions};
use common::engine::capacity::*;
use dope_test::fibers;

pub mod common;

#[test]
fn capacity_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary has one test; installation precedes every SQLite call.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker until release.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    collect_row_limit(runtime)?;
    collect_text_storage(runtime)?;
    scan_row_limit(runtime)?;
    parameter_limits(runtime)
}

fn collect_row_limit(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 3, 1 << 10, 2, 4 << 10, 100)?;
    assert!(
        matches!(
            {
                plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
                    |driver, mut database| {
                        try_seed(&mut database, &["a".into(), "b".into(), "c".into()], driver)?;
                        assert!(matches!(
                            fibers::TEST
                                .try_run(driver, all_entries(&mut database))
                                .map_err(plan::Error::Run)?,
                            Err(Error::CollectRows {
                                required: 3,
                                available: 2
                            })
                        ));
                        Ok(())
                    },
                )
            },
            Ok(Ok(()))
        ),
        "SQLite capacity scope failed"
    );
    Ok(())
}

fn collect_text_storage(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 3, 1_023, 3, 1_023, 100)?;
    assert!(
        matches!(
            {
                plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
                    |driver, mut database| {
                        try_seed(&mut database, &["a".repeat(600), "b".repeat(600)], driver)?;
                        assert!(matches!(
                            fibers::TEST
                                .try_run(driver, all_entries(&mut database))
                                .map_err(plan::Error::Run)?,
                            Err(Error::CollectValueBytes {
                                required: 600,
                                available: 399
                            })
                        ));
                        Ok(())
                    },
                )
            },
            Ok(Ok(()))
        ),
        "SQLite capacity scope failed"
    );
    Ok(())
}

fn scan_row_limit(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 2, 1 << 10, 2, 4 << 10, 100)?;
    assert!(
        matches!(
            {
                plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
                    |driver, mut database| {
                        try_seed(&mut database, &["a".into(), "b".into(), "c".into()], driver)?;
                        let scan =
                            scan_entries(&mut database, |_| ::core::ops::ControlFlow::Continue(()));
                        assert!(matches!(
                            fibers::TEST
                                .try_run(driver, scan)
                                .map_err(plan::Error::Run)?,
                            Err(Error::ScanRows { capacity: 2 })
                        ));
                        Ok(())
                    },
                )
            },
            Ok(Ok(()))
        ),
        "SQLite capacity scope failed"
    );
    Ok(())
}

fn parameter_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let (mut limits, memory) = try_settings(64, 2, 1 << 10, 2, 4 << 10, 100)?;
    limits.parameters.items = 2;
    assert!(
        matches!(
            {
                plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
                    |driver, mut database| {
                        try_seed(&mut database, &["small".into()], driver)?;
                        assert!(matches!(
                            fibers::TEST
                                .try_run(
                                    driver,
                                    CapacityDatabase::INSERT_ENTRY
                                        .execute(&mut database, (0_i64, ()),),
                                )
                                .map_err(plan::Error::Run)?,
                            Err(Error::ParameterCount {
                                expected: 2,
                                actual: 1
                            })
                        ));
                        assert!(matches!(
                            fibers::TEST
                                .try_run(
                                    driver,
                                    CapacityDatabase::INSERT_ENTRY
                                        .execute(&mut database, (0_i64, ("unused", (0_i64, ()))),),
                                )
                                .map_err(plan::Error::Run)?,
                            Err(Error::ParameterItems {
                                required: 3,
                                available: 2
                            })
                        ));
                        let name = "x".repeat(256);
                        assert!(matches!(
                            fibers::TEST
                                .try_run(driver, entries_named(&mut database, &name))
                                .map_err(plan::Error::Run)?,
                            Err(Error::ParameterBytes {
                                required: 256,
                                available: 64
                            })
                        ));
                        Ok(())
                    },
                )
            },
            Ok(Ok(()))
        ),
        "SQLite capacity scope failed"
    );
    let target = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    plan::Plan::<NativeParams>::try_new(target, limits, memory)?
        .try_run(|driver, mut database| {
            let stmt = NativeParams::VALUE;
            assert!(matches!(
                fibers::TEST
                    .try_run(driver, stmt.fetch_one::<i64, _>(&mut database, ()))
                    .map_err(plan::Error::Run)?,
                Err(Error::ParameterCount {
                    expected: 1,
                    actual: 0
                })
            ));
            assert!(matches!(
                fibers::TEST
                    .try_run(
                        driver,
                        stmt.fetch_one::<i64, _>(&mut database, (1_i64, (2_i64, (3_i64, ())))),
                    )
                    .map_err(plan::Error::Run)?,
                Err(Error::ParameterItems {
                    required: 3,
                    available: 2
                })
            ));
            let value = fibers::TEST
                .try_run(driver, stmt.fetch_one::<i64, _>(&mut database, (7_i64, ())))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert_eq!(value, 7);
            Ok(())
        })
        .expect("SQLite capacity scope failed")?;
    Ok(())
}
