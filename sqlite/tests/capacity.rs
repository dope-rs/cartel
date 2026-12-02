use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, Static, open};
use common::engine::capacity::*;
use dope_test::fibers;
use std::mem;

pub mod common;

#[test]
fn capacity_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once before native calls and keeps every owner local.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    collect_row_limit(runtime)?;
    collect_text_storage(runtime)?;
    scan_row_limit(runtime)?;
    parameter_limits(runtime)?;
    row_layout_and_payload(runtime)?;
    validate_shape_once(runtime)?;
    vm_work_is_interrupted(runtime)?;
    prepare_failure_retires(runtime)
}

fn collect_row_limit(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 3, 1 << 10, 2, 4 << 10, 100)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = connection.split();
                for (id, name) in [Static("a"), Static("b"), Static("c")].into_iter().enumerate() {
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (id as i64, (name, ()))).await?;
                }
                assert!(matches!(
                    CapacityDatabase::ALL_COLUMNS.collect::<(i64, String), _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::CollectRows { required: 3, available: 2 })
                ));
                Ok::<(), Error>(())
            }))
        }).expect("SQLite row capacity")
}

fn collect_text_storage(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 3, 1_023, 3, 1_023, 100)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = connection.split();
                for (id, name) in ["a".repeat(600), "b".repeat(600)].iter().enumerate() {
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (id as i64, (name, ()))).await?;
                }
                assert!(matches!(
                    CapacityDatabase::ALL_COLUMNS.collect::<(i64, String), _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::CollectValueBytes { required: 600, available: 399 })
                ));
                Ok::<(), Error>(())
            }))
        }).expect("SQLite retained capacity")
}

fn scan_row_limit(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 2, 1 << 10, 2, 4 << 10, 100)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = connection.split();
                for (id, name) in [Static("a"), Static("b"), Static("c")].into_iter().enumerate() {
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (id as i64, (name, ()))).await?;
                }
                assert!(matches!(
                    CapacityDatabase::ALL_COLUMNS.first::<(i64, String), _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::ScanRows { capacity: 2 })
                ));
                Ok::<(), Error>(())
            }))
        }).expect("SQLite scan capacity")
}

fn parameter_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let (mut limits, memory) = try_settings(64, 2, 1 << 10, 2, 4 << 10, 100)?;
    limits.parameters.items = 2;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, _) = connection.split();
                CapacityDatabase::INSERT_ENTRY.execute(&mut native, (0_i64, (Static("small"), ()))).await?;
                assert!(matches!(
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (0_i64, ())).await,
                    Err(Error::ParameterCount { expected: 2, actual: 1 })
                ));
                assert!(matches!(
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (0_i64, (Static("unused"), (0_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                let name = "x".repeat(256);
                assert!(matches!(
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (1_i64, (&name, ()))).await,
                    Err(Error::ParameterBytes { required: 256, available: 56 })
                ));
                assert!(matches!(
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (u64::MAX, (Static("u64"), ()))).await,
                    Err(Error::ParameterU64 { value: u64::MAX })
                ));
                assert!(matches!(
                    CapacityDatabase::INSERT_ENTRY.execute(&mut native, (usize::MAX, (Static("usize"), ()))).await,
                    Err(Error::ParameterUsize { value: usize::MAX })
                ));
                assert!(matches!(
                    CapacityDatabase::WIDE_INTEGER.value::<i32, _>(&mut native, ()).await,
                    Err(Error::ColumnI32 { column: 0, value: 2_147_483_648 })
                ));
                Ok::<(), Error>(())
            }))
        }).expect("SQLite parameters")?;
    let target = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    plan::Plan::<NativeParams>::try_new(target, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = connection.split();
                assert!(matches!(
                    NativeParams::VALUE.value::<i64, _>(&mut native, ()).await,
                    Err(Error::ParameterCount { expected: 1, actual: 0 })
                ));
                assert!(matches!(
                    NativeParams::VALUE.value::<i64, _>(&mut native, (1_i64, (2_i64, (3_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                assert_eq!(NativeParams::VALUE.value::<i64, _>(&mut native, (7_i64, ())).await?, 7);
                let empty = String::new();
                assert_eq!(NativeParams::VALUE.first::<Option<String>, _>(
                    &mut native, arena.reborrow(), (empty.as_str(), ()),
                ).await?, Some(""));
                let mut bytes = vec![0xca, 0xfe];
                let retained = NativeParams::VALUE.first::<Option<Vec<u8>>, _>(
                    &mut native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?;
                bytes.clear();
                assert_eq!(retained, Some(&[0xca, 0xfe][..]));
                assert_eq!(NativeParams::VALUE.first::<Option<Vec<u8>>, _>(
                    &mut native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?, Some(&[][..]));
                Ok::<(), Error>(())
            }))
        }).expect("SQLite native parameters")
}

fn row_layout_and_payload(runtime: Runtime) -> Result<(), plan::Error> {
    let exact = mem::size_of::<(i64, &str)>() + mem::size_of::<i64>() + "abc".len();
    let (limits, memory) = try_settings(4 << 10, 1, exact, 1, 4 << 10, 100)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, mut arena) = connection.split();
                    let row = CapacityDatabase::EXACT_ROW.first::<(i64, String), _>(
                        &mut native, arena.reborrow(), (),
                    ).await?;
                    assert_eq!(row, (7, "abc"));
                    Ok::<(), Error>(())
                }),
            )
        })
        .expect("SQLite exact row")?;
    let (limits, memory) = try_settings(4 << 10, 1, exact - 1, 1, 4 << 10, 100)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, mut arena) = connection.split();
                    assert!(matches!(
                        CapacityDatabase::EXACT_ROW.first::<(i64, String), _>(
                            &mut native, arena.reborrow(), (),
                        ).await,
                        Err(Error::RowBytes { required: 3, available: 2 })
                    ));
                    Ok::<(), Error>(())
                }),
            )
        })
        .expect("SQLite short row")
}

fn validate_shape_once(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 1, 1 << 10, 1, 4 << 10, 1)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = connection.split();
                assert!(matches!(
                    CapacityDatabase::RECURSIVE_SUM.value::<(i64, i64), _>(&mut native, ()).await,
                    Err(Error::ColumnCount { expected: 2, actual: 1 })
                ));
                CapacityDatabase::ADD_COLUMN.execute(&mut native, ()).await?;
                assert!(matches!(
                    CapacityDatabase::ALL_COLUMNS.optional_first::<(i64, String), _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::ColumnCount { expected: 2, actual: 3 })
                ));
                Ok::<(), Error>(())
            }))
        })
        .expect("SQLite column shape")
}

fn vm_work_is_interrupted(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = try_settings(4 << 10, 2, 1 << 10, 2, 4 << 10, 1)?;
    plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = connection.split();
                    assert!(matches!(
                        CapacityDatabase::RECURSIVE_SUM.value::<i64, _>(&mut native, ()).await,
                        Err(Error::WorkLimit { action: Action::Step, code })
                            if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
                    ));
                    Ok::<(), Error>(())
                }),
            )
        })
        .expect("SQLite work capacity")
}

fn prepare_failure_retires(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, mut memory) = try_settings(128, 4, 256, 2, 512, 10)?;
    memory.statement_bytes = 4 << 10;
    let result =
        plan::Plan::<CapacityDatabase>::try_new(open(runtime)?, limits, memory)?.try_install();
    assert!(
        matches!(result, Err(plan::Failure::Install(open::Error::Step(
        Error::StatementBytes { required, available },
    ))) if required > available && available == 4 << 10)
    );
    Ok(())
}
