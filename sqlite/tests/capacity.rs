use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::sql::Cursor as _;
use cartel_sqlite::{Action, Collect, Command, Error, First, Progress, Static, Value, open};
use common::engine::capacity::*;
use dope_fiber::{dope, fiber};
use dope_test::fibers;
use std::{mem, num::NonZero};

pub mod common;

#[test]
fn capacity_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once before native calls and keeps every owner local.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    row_limits(runtime)?;
    parameter_limits(runtime)?;
    row_layout_and_payload(runtime)?;
    validate_shape_once(runtime)?;
    prepare_failure_retires(runtime)
}

fn row_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.scan.row_bytes = 1_023;
    let mut memory = MEMORY;
    memory.results.bytes = 1_023;
    for rows in [2, 3] {
        limits.scan.rows = rows;
        plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
            .try_run("SQLite row limit", |driver, mut conn| {
                fibers::TEST.try_run(driver, fiber!('_ => async move {
                    let (mut native, mut arena) = conn.split();
                    let width = if rows == 3 { 600 } else { 1 };
                    for (id, name) in ["a".repeat(width), "b".repeat(width)].iter().enumerate() {
                        Db::INSERT_ENTRY.run::<Command, _>(&native, (), (id as i64, (name, ()))).await?;
                    }
                    if rows == 3 {
                        let counted = Db::ALL_COLUMNS.run::<Collect<CountedEntry>, _>(
                            &native, arena.reborrow(), (),
                        ).await?;
                        assert_eq!(counted.len(), 2);
                        let collected = Db::ALL_COLUMNS.run::<Collect<(i64, String)>, _>(
                            &native, arena.reborrow(), (),
                        ).await;
                        assert!(matches!(collected, Err(Error::CollectValueBytes { required: 600, available: 399 })));
                        let owned = Db::ALL_COLUMNS.run::<cartel_sqlite::All<(i64, String)>, _>(&native, (), ()).await;
                        assert!(matches!(owned,
                            Err(Error::CollectValueBytes { required: 600, available })
                                if available == 1_023 - 600 - size_of::<(i64, String)>()));
                        let mut cursor = Db::ALL_COLUMNS.cursor::<(i64, String), _>(&mut native, ());
                        let mut bytes = 0;
                        while let Some((_, text)) = cursor.next().await? {
                            bytes += text.len();
                        }
                        assert_eq!(bytes, 1_200);
                        drop(cursor);
                        Db::SHORTEN_NAMES.run::<Command, _>(&native, (), ()).await?;
                    }
                    Db::INSERT_ENTRY.run::<Command, _>(&native, (), (2_i64, (Static("c"), ()))).await?;
                    if rows == 2 {
                        assert!(matches!(
                            Db::ALL_COLUMNS.run::<First<(i64, String)>, _>(&native, arena.reborrow(), ()).await,
                            Err(Error::ScanRows { capacity: 2 })
                        ));
                    } else {
                        assert!(matches!(
                            Db::ALL_COLUMNS.run::<Collect<(i64, String)>, _>(&native, arena.reborrow(), ()).await,
                            Err(Error::CollectRows { required: 3, available: 2 })
                        ));
                    }
                    Ok::<(), Error>(())
                }))
            })?;
    }
    Ok(())
}

fn parameter_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.parameters.items = 2;
    limits.parameters.bytes = 64;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, MEMORY)?
        .try_run("SQLite parameters", |driver, conn| {
            fibers::TEST.try_run(driver, fiber!('_ => async move {
                Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (0_i64, (Static("small"), ()))).await?;
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (0_i64, ())).await,
                    Err(Error::ParameterCount { expected: 2, actual: 1 })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (0_i64, (Static("unused"), (0_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                let name = "x".repeat(256);
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (1_i64, (&name, ()))).await,
                    Err(Error::ParameterBytes { required: 256, available: 56 })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (u64::MAX, (Static("u64"), ()))).await,
                    Err(Error::ParameterU64 { value: u64::MAX })
                ));
                assert!(matches!(
                    Db::INSERT_ENTRY.run::<Command, _>(&conn, (), (usize::MAX, (Static("usize"), ()))).await,
                    Err(Error::ParameterUsize { value: usize::MAX })
                ));
                Ok::<(), Error>(())
            }))
        },
    )?;
    limits.parameters.bytes = MEMORY.statement_bytes;
    plan::Plan::<Native>::try_memory(runtime, &[], limits, MEMORY)?
        .try_run(
            "SQLite native parameters",
            |driver, mut conn| {
                fibers::TEST.try_run(driver, fiber!('_ => async move {
                let (native, mut arena) = conn.split();
                assert!(matches!(
                    Native::VALUE.run::<Value<i64>, _>(&native, (), ()).await,
                    Err(Error::ParameterCount { expected: 1, actual: 0 })
                ));
                assert!(matches!(
                    Native::VALUE.run::<Value<i64>, _>(&native, (), (1_i64, (2_i64, (3_i64, ())))).await,
                    Err(Error::ParameterItems { required: 3, available: 2 })
                ));
                assert!(matches!(Native::VALUE.run::<Value<i32>, _>(&native, (), (2_147_483_648_u32, ())).await,
                    Err(Error::ColumnInteger { column: 0, value: 2_147_483_648, signed: true, bits: 32 })));
                assert!(matches!(Native::VALUE.run::<Value<u64>, _>(&native, (), (-1_i8, ())).await,
                    Err(Error::ColumnInteger { column: 0, value, signed: false, bits: 64 }) if value == -1));
                let rounded = (1_i64 << 54) + (1 << 30) + 1;
                assert_eq!(Native::VALUE.run::<Value<f32>, _>(&native, (), (rounded, ())).await?, rounded as f32);
                assert_eq!(Native::VALUE.run::<Value<f32>, _>(&native, (), (1.5_f32, ())).await?, 1.5);
                let empty = String::new();
                assert_eq!(Native::VALUE.run::<First<Option<String>>, _>(
                    &native, arena.reborrow(), (empty.as_str(), ()),
                ).await?, Some(""));
                let mut bytes = vec![0xca, 0xfe];
                let retained = Native::VALUE.run::<First<Option<Vec<u8>>>, _>(
                    &native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?;
                bytes.clear();
                assert_eq!(retained, Some(&[0xca, 0xfe][..]));
                assert_eq!(Native::VALUE.run::<First<Option<Vec<u8>>>, _>(
                    &native, arena.reborrow(), (bytes.as_slice(), ()),
                ).await?, Some(&[][..]));
                Ok::<(), Error>(())
            }))
            },
        )
}

fn row_layout_and_payload(runtime: Runtime) -> Result<(), plan::Error> {
    let exact = mem::size_of::<(u8, &str)>() + mem::size_of::<i64>() + "abc".len();
    let mut limits = LIMITS;
    limits.scan.rows = 1;
    let mut memory = MEMORY;
    memory.results.rows = 1;
    for bytes in [exact, exact - 1] {
        limits.scan.row_bytes = bytes;
        plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_run(
            "SQLite row bytes",
            |driver, mut conn| {
                fibers::TEST.try_run(driver, fiber!('_ => async move {
                    let (native, mut arena) = conn.split();
                    let row = Db::EXACT_ROW.run::<First<(u8, String)>, _>(
                        &native, arena.reborrow(), (),
                    ).await;
                    if bytes == exact {
                        assert_eq!(row?, (7, "abc"));
                    } else {
                        assert!(matches!(row, Err(Error::RowBytes { required: 3, available: 2 })));
                    }
                    Ok::<(), Error>(())
                }))
            },
        )?;
    }
    Ok(())
}

fn validate_shape_once(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.scan.rows = 1;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN);
    limits.work.cleanup = limits.work.call.progress;
    let mut memory = MEMORY;
    memory.results.rows = 1;
    plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_run(
        "SQLite column shape",
        |driver, mut conn| {
            fibers::TEST.try_run(
                driver,
                fiber!('_ => async move {
                    let (native, mut arena) = conn.split();
                    assert!(matches!(
                        Db::RECURSIVE_SUM.run::<Value<(i64, i64)>, _>(&native, (), ()).await,
                        Err(Error::ColumnCount { expected: 2, actual: 1 })
                    ));
                    assert!(matches!(
                        Db::RECURSIVE_SUM.run::<Value<i64>, _>(&native, (), ()).await,
                        Err(Error::WorkLimit { action: Action::Step, code })
                            if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
                    ));
                    Db::ADD_COLUMN.run::<Command, _>(&native, (), ()).await?;
                    assert!(matches!(
                        Db::ALL_COLUMNS.run::<First<(i64, String), false>, _>(
                            &native, arena.reborrow(), (),
                        ).await,
                        Err(Error::ColumnCount { expected: 2, actual: 3 })
                    ));
                    Ok::<(), Error>(())
                }),
            )
        },
    )
}

fn prepare_failure_retires(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.parameters.bytes = 128;
    limits.scan.rows = 4;
    limits.scan.row_bytes = 256;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(9));
    limits.work.cleanup = limits.work.call.progress;
    let mut memory = MEMORY;
    memory.results.bytes = 512;
    memory.statement_bytes = 4 << 10;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_install()?;
    assert!(
        matches!(result, Err(open::RunError::Install(open::Error::Step(
        Error::StatementBytes { required, available },
    ))) if required > available && available == 4 << 10)
    );
    Ok(())
}
