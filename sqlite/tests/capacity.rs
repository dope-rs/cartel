use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{
    Action, Collect, Command, Error, First, OpenOptions, Progress, Static, Value, open,
};
use common::engine::capacity::*;
use dope_test::fibers;
use std::{mem, num::NonZero};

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
    let mut limits = LIMITS;
    limits.scan.rows = 3;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = conn.split();
                for (id, name) in [Static("a"), Static("b"), Static("c")].into_iter().enumerate() {
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (id as i64, (name, ()))).await?;
                }
                assert!(matches!(
                    Db::ALL_COLUMNS.run::<Collect<(i64, String)>, _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::CollectRows { required: 3, available: 2 })
                ));
                Ok::<(), Error>(())
            }))
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite row capacity")
}

fn collect_text_storage(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.scan.rows = 3;
    limits.scan.row_bytes = 1_023;
    let mut memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    memory.results.rows = 3;
    memory.results.bytes = 1_023;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, mut arena) = conn.split();
                        for (id, name) in ["a".repeat(600), "b".repeat(600)].iter().enumerate() {
                            Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (id as i64, (name, ()))).await?;
                        }
                        assert!(matches!(
                            Db::ALL_COLUMNS.run::<Collect<(i64, String)>, _>(
                                &mut native, arena.reborrow(), (),
                            ).await,
                            Err(Error::CollectValueBytes { required: 600, available: 399 })
                        ));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite retained capacity")
}

fn scan_row_limit(runtime: Runtime) -> Result<(), plan::Error> {
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, LIMITS, MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = conn.split();
                for (id, name) in [Static("a"), Static("b"), Static("c")].into_iter().enumerate() {
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (id as i64, (name, ()))).await?;
                }
                assert!(matches!(
                    Db::ALL_COLUMNS.run::<First<(i64, String)>, _>(
                        &mut native, arena.reborrow(), (),
                    ).await,
                    Err(Error::ScanRows { capacity: 2 })
                ));
                Ok::<(), Error>(())
            }))
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite scan capacity")
}

fn parameter_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.parameters.items = 2;
    limits.parameters.bytes = 64;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, MEMORY)?
        .try_run(|driver, mut conn| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, _) = conn.split();
                Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (0_i64, (Static("small"), ()))).await?;
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (0_i64, ())).await,
                    Err(Error::ParameterCount { expected: 2, actual: 1 })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (0_i64, (Static("unused"), (0_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                let name = "x".repeat(256);
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (1_i64, (&name, ()))).await,
                    Err(Error::ParameterBytes { required: 256, available: 56 })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (u64::MAX, (Static("u64"), ()))).await,
                    Err(Error::ParameterU64 { value: u64::MAX })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&mut native, (), (usize::MAX, (Static("usize"), ()))).await,
                    Err(Error::ParameterUsize { value: usize::MAX })
                ));
                assert!(matches!(
                    Db::WIDE_INTEGER.run::<Value<i32>, _>(&mut native, (), ()).await,
                    Err(Error::ColumnI32 { column: 0, value: 2_147_483_648 })
                ));
                Ok::<(), Error>(())
            }))
        },
        |native| native.expect("native runtime"),
    ).expect("SQLite parameters")?;
    let target = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    plan::Plan::<Native>::try_new(target, limits, MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, mut arena) = conn.split();
                assert!(matches!(
                    Native::VALUE.run::<Value<i64>, _>(&mut native, (), ()).await,
                    Err(Error::ParameterCount { expected: 1, actual: 0 })
                ));
                assert!(matches!(
                    Native::VALUE.run::<Value<i64>, _>(&mut native, (), (1_i64, (2_i64, (3_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                assert_eq!(Native::VALUE.run::<Value<i64>, _>(&mut native, (), (7_i64, ())).await?, 7);
                let empty = String::new();
                assert_eq!(Native::VALUE.run::<First<Option<String>>, _>(
                    &mut native, arena.reborrow(), (empty.as_str(), ()),
                ).await?, Some(""));
                let mut bytes = vec![0xca, 0xfe];
                let retained = Native::VALUE.run::<First<Option<Vec<u8>>>, _>(
                    &mut native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?;
                bytes.clear();
                assert_eq!(retained, Some(&[0xca, 0xfe][..]));
                assert_eq!(Native::VALUE.run::<First<Option<Vec<u8>>>, _>(
                    &mut native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?, Some(&[][..]));
                Ok::<(), Error>(())
            }))
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite native parameters")
}

fn row_layout_and_payload(runtime: Runtime) -> Result<(), plan::Error> {
    let exact = mem::size_of::<(i64, &str)>() + mem::size_of::<i64>() + "abc".len();
    let mut limits = LIMITS;
    limits.scan.rows = 1;
    limits.scan.row_bytes = exact;
    let mut memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    memory.results.rows = 1;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, mut arena) = conn.split();
                        let row = Db::EXACT_ROW.run::<First<(i64, String)>, _>(
                            &mut native, arena.reborrow(), (),
                        ).await?;
                        assert_eq!(row, (7, "abc"));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite exact row")?;
    limits.scan.row_bytes = exact - 1;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, mut arena) = conn.split();
                        assert!(matches!(
                            Db::EXACT_ROW.run::<First<(i64, String)>, _>(
                                &mut native, arena.reborrow(), (),
                            ).await,
                            Err(Error::RowBytes { required: 3, available: 2 })
                        ));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite short row")
}

fn validate_shape_once(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.scan.rows = 1;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN);
    limits.work.cleanup = limits.work.call.progress;
    let mut memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    memory.results.rows = 1;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, mut arena) = conn.split();
                        assert!(matches!(
                            Db::RECURSIVE_SUM.run::<Value<(i64, i64)>, _>(&mut native, (), ()).await,
                            Err(Error::ColumnCount { expected: 2, actual: 1 })
                        ));
                        Db::ADD_COLUMN.run::<Command, _>(&mut native, (), ()).await?;
                        assert!(matches!(
                            Db::ALL_COLUMNS.run::<First<(i64, String), false>, _>(
                                &mut native, arena.reborrow(), (),
                            ).await,
                            Err(Error::ColumnCount { expected: 2, actual: 3 })
                        ));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite column shape")
}

fn vm_work_is_interrupted(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN);
    limits.work.cleanup = limits.work.call.progress;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = conn.split();
                        assert!(matches!(
                            Db::RECURSIVE_SUM.run::<Value<i64>, _>(&mut native, (), ()).await,
                            Err(Error::WorkLimit { action: Action::Step, code })
                                if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
                        ));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite work capacity")
}

fn prepare_failure_retires(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.parameters.bytes = 128;
    limits.scan.rows = 4;
    limits.scan.row_bytes = 256;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(9));
    limits.work.cleanup = limits.work.call.progress;
    let mut memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    memory.results.bytes = 512;
    memory.statement_bytes = 4 << 10;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_install(|native| native.expect("native runtime"));
    assert!(
        matches!(result, Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(
        Error::StatementBytes { required, available },
    )))) if required > available && available == 4 << 10)
    );
    Ok(())
}
