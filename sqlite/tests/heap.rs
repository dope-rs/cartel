use crate::common::{AssertReclaimed, plan};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, Progress, open};
use common::engine::heap::*;
use dope_core::{executor::Build as _, platform::thread};
use dope_runtime::process::{self, lifecycle};
use dope_test::fibers;
use std::{num::NonZero, time::Duration};

pub mod common;

#[test]
fn heap_contracts() -> Result<(), plan::Error> {
    // SAFETY: this sole test installs SQLite before workers and retains native custody.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    nested_connections_keep_their_heaps(runtime)?;
    realloc_recovers(runtime)?;
    column_reset_recovery(runtime)?;
    failed_query_keeps_reset(runtime)?;
    reset_cleanup_receipts(runtime)?;
    heaps_are_isolated(runtime)
}

fn nested_connections_keep_their_heaps(runtime: Runtime) -> Result<(), plan::Error> {
    use common::catalog::{self, STABLE_COMMANDS, Stable};
    use dope_test::harness::support::file::Directory;

    let dir = Directory::try_with(&std::env::temp_dir(), "cartel-sqlite-heaps", |removed| {
        removed.expect("remove databases")
    })
    .expect("database directory");
    let business = catalog::open(runtime, &dir.path().join("business.db"))?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    let ledger = catalog::open(runtime, &dir.path().join("ledger.db"))?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    let large = cartel_sqlite::Memory {
        sqlite_bytes: common::MEMORY.sqlite_bytes,
        ..MEMORY
    };
    let ledger = plan::Plan::<Stable>::try_new(ledger, LIMITS, MEMORY)?;
    plan::Plan::<Stable>::try_new(business, LIMITS, large)?
        .try_run(|driver, mut business| {
            ledger
                .try_run(|driver, mut connection| {
                    let (mut native, _) = connection.split();
                    fibers::TEST.try_run(driver, Stable::INSERT.execute(&mut native, (2_i64, ())))
                })
                .expect("ledger cleanup")
                .expect("ledger insert");
            let (mut native, _) = business.split();
            let rows =
                fibers::TEST.try_run(driver, Stable::COUNT.value::<i64, _>(&mut native, ()))?;
            assert_eq!(rows.expect("business count"), 1);
            Ok(Ok(()))
        })
        .expect("business cleanup")
}

fn realloc_recovers(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
        |driver, mut database| {
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = database.split();
                        for rows in [16_i64, 256, 16] {
                            let result = HeapDatabase::GROW.value::<i64, _>(&mut native, (rows, ())).await;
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
    );
    result.expect("growing allocation cleanup scope")
}

fn column_reset_recovery(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
        |driver, mut database| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = database.split();
                    HeapDatabase::INSERT_SMALL.execute(&mut native, ()).await?;
                    let mut txn = native.transaction().await?;
                    let result = HeapDatabase::MATERIALIZE.value::<i64, _>(&mut txn, ()).await;
                    assert!(
                        matches!(&result, Err(Error::Sqlite {
                            action: Action::ColumnBlob, code,
                        }) if code.primary() == 7),
                        "blob materialization: {result:?}"
                    );
                    let result = HeapDatabase::CHECK.value::<i64, _>(&mut txn, ()).await;
                    assert!(
                        matches!(&result, Err(Error::TransactionAborted {
                            action: Action::Reset, code,
                        }) if code.primary() == 7),
                        "aborted transaction: {result:?}"
                    );
                    drop(txn);
                    let result = HeapDatabase::CHECK.value::<i64, _>(&mut native, ()).await;
                    assert!(
                        matches!(&result, Err(Error::Sqlite {
                            action: Action::Reset, code,
                        }) if code.primary() == 7),
                        "deferred reset: {result:?}"
                    );
                    let value = HeapDatabase::CHECK.value::<i64, _>(&mut native, ()).await?;
                    assert_eq!(value, 1);
                    Ok::<(), Error>(())
                }),
            )
        },
    );
    result.expect("column failure cleanup scope")
}

fn failed_query_keeps_reset(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_app(
        |driver| {
            let mut database = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = database.split();
                        HeapDatabase::INSERT_SMALL.execute(&mut native, ()).await?;
                        let mut txn = native.transaction().await?;
                        let value = HeapDatabase::MATERIALIZE.value::<i64, _>(&mut txn, ()).await?;
                        Ok::<_, Error>(value)
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        &mut AssertReclaimed,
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

fn reset_cleanup_receipts(runtime: Runtime) -> Result<(), plan::Error> {
    let (mut limits, memory) = (LIMITS, MEMORY);
    limits.work.cleanup = Progress::new(NonZero::<u64>::MIN);
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_app(
        |driver| {
            {
                let mut conn = driver.root_client().map_err(plan::Error::Client)?;
                let (mut native, _) = conn.split();
                fibers::TEST
                    .try_run(
                        driver,
                        HeapDatabase::INSERT_SMALL.execute(&mut native, ()),
                    )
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
                            let result = HeapDatabase::LOCAL_BLOB.value::<i64, _>(&mut txn, ()).await;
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
                    .try_run(
                        driver,
                        HeapDatabase::CHECK.value::<i64, _>(&mut native, ()),
                    )
                    .map_err(plan::Error::Run)?;
                assert!(
                    matches!(&result, Err(Error::Sqlite {
                        action: Action::Reset, code,
                    }) if code.primary() == 7),
                    "retained reset: {result:?}"
                );
                let result = fibers::TEST
                    .try_run(
                        driver,
                        HeapDatabase::CHECK.value::<i64, _>(&mut native, ()),
                    )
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
                    .try_run(
                        driver,
                        HeapDatabase::CHECK.value::<i64, _>(&mut native, ()),
                    )
                    .map_err(plan::Error::Run)?;
                assert!(matches!(result, Err(Error::ConnectionPoisoned)));
                limited = true;
                break;
            }
            assert!(limited, "cleanup progress limit was not reached");
            Ok(())
        },
        &mut AssertReclaimed,
    );
    result
        .expect("SQLite scope")
        .expect("reset and cleanup scope")
}

fn heaps_are_isolated(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let healthy = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?;
    let layout = healthy.layout();
    healthy
        .try_run(|driver, mut connection| {
            let (mut native, _) = connection.split();
            let (main, worker) = lifecycle::Main::try_pair().expect("worker lifecycle");
            let ((observed, stopped), ()) = thread::raw::scope(
                move || {
                    let outcome = worker.run(|source| {
                        let storage = open(runtime)?
                            .plan::<HeapDatabase>(limits, memory)
                            .map_err(plan::Error::Plan)?;
                        let mut report = AssertReclaimed;
                        let result = source.try_build(layout).map(|generation| {
                            generation.try_run(
                                storage,
                                (),
                                |(), storage, core| {
                                    let mut cleanup = open::Completion::new();
                                    let installed = core
                                        .drive(storage.pinned().install(&mut cleanup))
                                        .expect("worker installation driver")
                                        .expect("worker database");
                                    let (exhausted, stopped) = core
                                        .with_app(installed, |app| {
                                            let mut connection =
                                                app.root_client().expect("worker client");
                                            let (mut native, _) = connection.split();
                                            let exhausted = fibers::TEST.try_run(
                                                app,
                                                HeapDatabase::GROW
                                                    .value::<i64, _>(&mut native, (256_i64, ())),
                                            );
                                            let stopped =
                                                app.run_for(Duration::from_secs(5)).map(|_| ());
                                            (exhausted, stopped)
                                        })
                                        .expect("worker session");
                                    assert!(matches!(exhausted, Ok(Err(Error::Sqlite {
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
                        matches!(outcome, lifecycle::Outcome::Done(())),
                        "SQLite worker terminal"
                    );
                },
                process::STACK,
                |join| {
                    let result = main.run(Duration::from_secs(5), || {
                        fibers::TEST.try_run(
                            driver,
                            HeapDatabase::GROW.value::<i64, _>(&mut native, (1_i64, ())),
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
        })
        .expect("healthy SQLite scope")?;
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_count(HeapDatabase::CHECK);
    assert_eq!(result.expect("subsequent SQLite scope")?, 1);
    Ok(())
}
