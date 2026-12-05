use crate::common::{Shutdown, plan};
use cartel_sqlite::OpenOptions;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Command, Error, Memory, Progress, Value, open};
use common::engine::heap::*;
use dope_core::{
    executor::{Build as _, session::Session},
    platform::thread,
};
use dope_runtime::process::{self, control};
use dope_test::fibers;
use std::{env, num::NonZero, time::Duration};

pub mod common;

#[test]
fn heap_contracts() -> Result<(), plan::Error> {
    let memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    // SAFETY: this sole test installs SQLite before workers and retains native custody.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    nested_heaps(runtime, memory)?;
    realloc_recovers(runtime, memory)?;
    column_reset_recovery(runtime, memory)?;
    failed_query_keeps_reset(runtime, memory)?;
    reset_cleanup_receipts(runtime, memory)?;
    heaps_are_isolated(runtime, memory)
}

fn nested_heaps(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    use common::catalog::{STABLE_COMMANDS, Stable};
    use dope_test::harness::support::file::Directory;

    let dir = Directory::try_with(&env::temp_dir(), "cartel-sqlite-heaps", |removed| {
        removed.expect("remove databases")
    })
    .expect("database directory");
    let business = OpenOptions::new()
        .open(runtime, &dir.path().join("business.db"))
        .map_err(plan::Error::Client)?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    let ledger = OpenOptions::new()
        .open(runtime, &dir.path().join("ledger.db"))
        .map_err(plan::Error::Client)?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    let large = cartel_sqlite::Memory {
        sqlite_bytes: common::MEMORY.ok_or(plan::Error::Lookaside)?.sqlite_bytes,
        ..memory
    };
    let ledger = plan::Plan::<Stable>::try_new(ledger, LIMITS, memory)?;
    plan::Plan::<Stable>::try_new(business, LIMITS, large)?
        .try_run(
            |driver, mut business| {
                ledger
                    .try_run(
                        |driver, mut conn| {
                            let (mut native, _) = conn.split();
                            fibers::TEST.try_run(
                                driver,
                                Stable::INSERT.run::<Command, _>(&mut native, (), (2_i64, ())),
                            )
                        },
                        |native| native.expect("native runtime"),
                    )
                    .expect("ledger cleanup")
                    .expect("ledger insert");
                let (mut native, _) = business.split();
                let rows = fibers::TEST.try_run(
                    driver,
                    Stable::COUNT.run::<Value<i64>, _>(&mut native, (), ()),
                )?;
                assert_eq!(rows.expect("business count"), 1);
                Ok(Ok(()))
            },
            |native| native.expect("native runtime"),
        )
        .expect("business cleanup")
}

fn realloc_recovers(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    let limits = LIMITS;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_run(
        |driver, mut database| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = database.split();
                    for rows in [16_i64, 256, 16] {
                        let result = Db::GROW.run::<Value<i64>, _>(&mut native, (), (rows, ())).await;
                        if rows == 256 {
                            assert!(
                                matches!(&result, Err(Error::Sqlite {
                                    action: Action::Step, code,
                                }) if code.primary() == 7),
                                "growing allocation: {result:?}"
                            );
                        } else {
                            assert_eq!(result?, 16 * 1024 + 15);
                        }
                    }
                    Ok::<(), Error>(())
                }),
            )
        },
        |native| native.expect("native runtime"),
    );
    result.expect("growing allocation cleanup scope")
}

fn column_reset_recovery(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    let limits = LIMITS;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_run(
        |driver, mut database| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = database.split();
                    Db::INSERT_SMALL.run::<Command, _>(&mut native, (), ()).await?;
                    let mut txn = native.transaction().await?;
                    let result = Db::MATERIALIZE.run::<Value<i64>, _>(&mut txn, (), ()).await;
                    assert!(
                        matches!(&result, Err(Error::Sqlite {
                            action: Action::ColumnBlob, code,
                        }) if code.primary() == 7),
                        "blob materialization: {result:?}"
                    );
                    let result = Db::CHECK.run::<Value<i64>, _>(&mut txn, (), ()).await;
                    assert!(
                        matches!(&result, Err(Error::TransactionAborted {
                            action: Action::Reset, code,
                        }) if code.primary() == 7),
                        "aborted transaction: {result:?}"
                    );
                    drop(txn);
                    let result = Db::CHECK.run::<Value<i64>, _>(&mut native, (), ()).await;
                    assert!(
                        matches!(&result, Err(Error::Sqlite {
                            action: Action::Reset, code,
                        }) if code.primary() == 7),
                        "deferred reset: {result:?}"
                    );
                    let value = Db::CHECK.run::<Value<i64>, _>(&mut native, (), ()).await?;
                    assert_eq!(value, 1);
                    Ok::<(), Error>(())
                }),
            )
        },
        |native| native.expect("native runtime"),
    );
    result.expect("column failure cleanup scope")
}

fn failed_query_keeps_reset(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    let limits = LIMITS;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_app(
        |driver| {
            let mut database = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = database.split();
                        Db::INSERT_SMALL.run::<Command, _>(&mut native, (), ()).await?;
                        let mut txn = native.transaction().await?;
                        let value = Db::MATERIALIZE.run::<Value<i64>, _>(&mut txn, (), ()).await?;
                        Ok::<_, Error>(value)
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        &mut Shutdown,
        |native| native.expect("native runtime"),
    );
    assert!(
        matches!(&result, Err(plan::Cause::Cleanup {
            output: Ok(Ok(Err(plan::Error::Call(Error::Sqlite {
                action: Action::ColumnBlob, code: primary,
            })))),
            first: Error::Sqlite { action: Action::Reset, code: reset },
            second: None,
        }) if primary.primary() == 7 && reset.primary() == 7),
        "query and reset failures: {result:?}"
    );
    Ok(())
}

fn reset_cleanup_receipts(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    limits.work.cleanup = Progress::new(NonZero::<u64>::MIN);
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?.try_app(
        |driver| {
            {
                let mut conn = driver.root_client().map_err(plan::Error::Client)?;
                let (mut native, _) = conn.split();
                fibers::TEST
                    .try_run(driver, Db::INSERT_SMALL.run::<Command, _>(&mut native, (), ()))
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
            }
            let mut limited = false;
            for _ in 0..1_000 {
                let mut conn = driver.root_client().map_err(plan::Error::Client)?;
                fibers::TEST
                    .try_run(
                        driver,
                        dope_fiber::fiber!('_ => async move {
                            let (mut native, _) = conn.split();
                            let mut txn = native.transaction().await?;
                            let result = Db::LOCAL_BLOB.run::<Value<i64>, _>(&mut txn, (), ()).await;
                            assert!(
                                matches!(&result, Err(Error::Sqlite {
                                    action: Action::ColumnBlob, code,
                                }) if code.primary() == 7),
                                "local materialization: {result:?}"
                            );
                            drop(txn);
                            drop(native);
                            drop(conn);
                            Ok::<(), Error>(())
                        }),
                    )
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                fibers::TEST
                    .try_run(driver, fibers::Yield::new())
                    .map_err(plan::Error::Run)?;
                let mut conn = driver.root_client().map_err(plan::Error::Client)?;
                let (mut native, _) = conn.split();
                let result = fibers::TEST
                    .try_run(driver, Db::CHECK.run::<Value<i64>, _>(&mut native, (), ()))
                    .map_err(plan::Error::Run)?;
                assert!(
                    matches!(&result, Err(Error::Sqlite {
                        action: Action::Reset, code,
                    }) if code.primary() == 7),
                    "retained reset: {result:?}"
                );
                let result = fibers::TEST
                    .try_run(driver, Db::CHECK.run::<Value<i64>, _>(&mut native, (), ()))
                    .map_err(plan::Error::Run)?;
                if matches!(result, Ok(1)) {
                    continue;
                }
                assert!(
                    matches!(&result, Err(Error::WorkLimit {
                        action: Action::Step, code,
                    }) if code.primary() == 9),
                    "retained cleanup: {result:?}"
                );
                let result = fibers::TEST
                    .try_run(driver, Db::CHECK.run::<Value<i64>, _>(&mut native, (), ()))
                    .map_err(plan::Error::Run)?;
                assert!(matches!(result, Err(Error::ConnectionPoisoned)));
                limited = true;
                break;
            }
            assert!(limited, "cleanup progress limit was not reached");
            Ok(())
        },
        &mut Shutdown,
        |native| native.expect("native runtime"),
    );
    result.expect("reset and cleanup scope")
}

fn heaps_are_isolated(runtime: Runtime, memory: Memory) -> Result<(), plan::Error> {
    let limits = LIMITS;
    let healthy = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?;
    let layout = healthy.layout();
    healthy
        .try_run(
            |driver, mut conn| {
                let (mut native, _) = conn.split();
                let (main, worker) = control::Main::try_pair().expect("worker lifecycle");
                let ((observed, stopped), ()) = thread::Join::scope(
                    move || {
                        let outcome = worker.run(|source| {
                            let storage = OpenOptions::new()
                                .open_memory(runtime)
                                .map_err(plan::Error::Client)?
                                .commands(COMMANDS)
                                .map_err(plan::Error::Client)?
                                .plan::<Db>(limits, memory)
                                .map_err(plan::Error::Plan)?;
                            let mut report = Shutdown;
                            let result = source.try_build(layout).map(|session| {
                                session.try_run(
                                    storage,
                                    (),
                                    |(), storage, core| {
                                        let mut cleanup = open::Completion::new();
                                        let live = core
                                            .drive(storage.pinned().install(&mut cleanup))
                                            .expect("worker installation driver")
                                            .expect("worker database");
                                        let (spent, stopped) = Session::run(core, live, |app| {
                                            let mut conn =
                                                app.root_client().expect("worker client");
                                            let (mut native, _) = conn.split();
                                            let spent = fibers::TEST.try_run(
                                                app,
                                                Db::GROW.run::<Value<i64>, _>(
                                                    &mut native,
                                                    (),
                                                    (256_i64, ()),
                                                ),
                                            );
                                            let stopped =
                                                app.run(Duration::from_secs(5)).map(|_| ());
                                            (spent, stopped)
                                        })
                                        .expect("worker session");
                                        assert!(matches!(spent, Ok(Err(Error::Sqlite {
                                action: Action::Step, code,
                            })) if code.primary() == libsqlite3_sys::SQLITE_NOMEM));
                                        stopped.expect("worker shutdown");
                                        cleanup.take().expect("worker database cleanup");
                                    },
                                    &mut report,
                                )
                            });
                            assert!(matches!(result, Ok(Ok(()))), "SQLite worker scope");
                            Ok::<(), plan::Error>(())
                        });
                        assert!(
                            matches!(outcome, control::Outcome::Done(())),
                            "SQLite worker terminal"
                        );
                    },
                    process::STACK,
                    |join| {
                        let result = main.run(Duration::from_secs(5), || {
                            fibers::TEST.try_run(
                                driver,
                                Db::GROW.run::<Value<i64>, _>(&mut native, (), (1_i64, ())),
                            )
                        });
                        (result, join.finish())
                    },
                )
                .expect("SQLite worker start and join");
                stopped.expect("SQLite worker stop");
                let rows = observed
                    .expect("worker readiness")
                    .expect("healthy driver")
                    .expect("healthy query");
                assert_eq!(rows, 1024);
                Ok(Ok(()))
            },
            |native| native.expect("native runtime"),
        )
        .expect("healthy SQLite scope")?;
    let result = plan::Plan::<Db>::try_memory(runtime, COMMANDS, limits, memory)?
        .try_count(Db::CHECK, |native| native.expect("native runtime"));
    assert_eq!(result.expect("subsequent SQLite scope")?, 1);
    Ok(())
}
