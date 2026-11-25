use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, open};
use common::engine::capacity::*;
use dope_runtime::topology;
use dope_test::fibers;
use std::mem;

pub mod common;

#[test]
fn capacity_rows() -> Result<(), plan::Error> {
    // SAFETY: this binary's only SQLite test initializes it before any other call.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    integer_error_is_exact(runtime)?;
    vm_work_is_interrupted(runtime)?;
    row_layout_and_payload(runtime)?;
    validate_shape_once(runtime)?;
    prepare_failure_retires(runtime)
}

fn integer_error_is_exact(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(64, 2, 1 << 10, 2, 4 << 10, 100)?;
    {
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
            |driver, mut database| {
                let error = (fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::INSERT_ENTRY
                            .execute(&mut database, (u64::MAX, ("u64", ()))),
                    )
                    .map_err(plan::Error::Run)?)
                .expect_err("maximum u64 fit SQLite INTEGER");
                assert!(matches!(error, Error::ParameterU64 { value: u64::MAX }));

                let error = (fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::INSERT_ENTRY
                            .execute(&mut database, (usize::MAX, ("usize", ()))),
                    )
                    .map_err(plan::Error::Run)?)
                .expect_err("maximum usize fit SQLite INTEGER");
                assert!(matches!(error, Error::ParameterUsize { value: usize::MAX }));

                let error = (fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::WIDE_INTEGER.fetch_one::<i32>(&mut database, ()),
                    )
                    .map_err(plan::Error::Run)?)
                .expect_err("wide SQLite integer fit i32");
                assert!(matches!(
                    error,
                    Error::ColumnI32 {
                        column: 0,
                        value: 2_147_483_648,
                    }
                ));
                Ok(())
            },
        )
    }
    .expect("SQLite capacity scope failed")?;
    Ok(())
}

fn vm_work_is_interrupted(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 2, 1 << 10, 2, 4 << 10, 1)?;
    {
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
            |driver, mut database| {
                let result = fibers::TEST.try_run(
                    driver,
                    CapacityDatabase::RECURSIVE_SUM.fetch_one::<i64>(&mut database, ()),
                );
                assert!(matches!(
                    result,
                    Ok(Err(Error::WorkLimit { action: Action::Step, code }))
                        if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
                ));
                Ok(())
            },
        )
    }
    .expect("SQLite capacity scope failed")?;
    Ok(())
}

fn row_layout_and_payload(runtime: Runtime) -> Result<(), plan::Error> {
    let name = "abc";
    let exact = mem::size_of::<EntryRef<'_, String>>() + mem::size_of::<i64>() + name.len();
    let (limits, memory) = try_settings(4 << 10, 1, exact, 1, 4 << 10, 100)?;
    {
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
            |driver, mut database| {
                let found = fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::EXACT_ROW.fetch_one::<Entry>(&mut database, ()),
                    )
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                assert_eq!(found.id, 7);
                assert_eq!(found.name, name);
                Ok(())
            },
        )
    }
    .expect("SQLite capacity scope failed")?;
    let (limits, memory) = try_settings(4 << 10, 1, exact - 1, 1, 4 << 10, 100)?;
    {
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
            |driver, mut database| {
                assert!(matches!(
                    fibers::TEST
                        .try_run(
                            driver,
                            CapacityDatabase::EXACT_ROW.fetch_one::<Entry>(&mut database, ()),
                        )
                        .map_err(plan::Error::Run)?,
                    Err(Error::RowBytes {
                        required: 3,
                        available: 2
                    })
                ));
                Ok(())
            },
        )
    }
    .expect("SQLite capacity scope failed")?;
    Ok(())
}

fn validate_shape_once(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 1, 1 << 10, 1, 4 << 10, 1)?;
    {
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
            |driver, mut database| {
                let error = (fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::RECURSIVE_SUM.fetch_one::<(i64, i64)>(&mut database, ()),
                    )
                    .map_err(plan::Error::Run)?)
                .expect_err("invalid result shape was accepted");
                assert!(matches!(
                    error,
                    Error::ColumnCount {
                        expected: 2,
                        actual: 1
                    }
                ));
                fibers::TEST
                    .try_run(
                        driver,
                        CapacityDatabase::ADD_COLUMN.execute(&mut database, ()),
                    )
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                assert!(matches!(
                    fibers::TEST
                        .try_run(
                            driver,
                            CapacityDatabase::ALL_COLUMNS
                                .fetch_optional::<Entry>(&mut database, ()),
                        )
                        .map_err(plan::Error::Run)?,
                    Err(Error::ColumnCount {
                        expected: 2,
                        actual: 3
                    })
                ));
                Ok(())
            },
        )
    }
    .expect("SQLite capacity scope failed")?;
    Ok(())
}

#[test]
fn catalog_reservation() {
    let (_, memory) = try_settings(128, 4, 256, 2, 512, 10).expect("SQLite capacity settings");
    let reserved = (memory.reservation::<CapacityDatabase>()).expect("catalog reserved overflowed");
    assert_eq!(reserved.sqlite_bytes, 4 << 20);
    assert_eq!(reserved.result_bytes, 512);
    assert_eq!(reserved.lookaside_bytes, 128 * 64);
    assert!(reserved.statements.slots_bytes > 0);
    assert_eq!(
        reserved.backing_bytes,
        reserved.control_bytes
            + reserved.sqlite_bytes
            + reserved.result_bytes
            + reserved.statements.slots_bytes
            + reserved.lookaside_bytes
    );
    assert_eq!(
        reserved.targets.retained,
        reserved.targets.statements + reserved.targets.pager
    );
    assert!(reserved.targets.retained <= reserved.sqlite_capacity);
}

fn prepare_failure_retires(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, mut memory) = try_settings(128, 4, 256, 2, 512, 10)?;
    memory.statement_bytes = 4 << 10;
    let result =
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_install();
    assert!(matches!(
        result,
        Err(plan::Failure::Install(
            topology::InstallError::Install(open::Error::Step(
                Error::StatementBytes {
                    required,
                    available,
                }
            ))
        )) if required > available && available == 4 << 10
    ));
    Ok(())
}
