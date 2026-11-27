use crate::common::{assert_reclaimed, plan};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, Progress, open};
use common::engine::heap::*;
use dope_core::{
    driver::life::{creation, domain},
    executor::{self, Build as _, session},
    platform::thread,
};
use dope_runtime::process::{self, lifecycle};
use dope_test::{fibers, scope};
use std::{num::NonZero, ptr::NonNull, time::Duration};

pub mod common;

#[test]
fn heap_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary has one test; installation precedes every SQLite call
    // and worker start. Only Cartel uses installed SQLite; Core handles and
    // allocations remain exclusively owned by their originating worker until release.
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
    let database = |name: &str, sqlite_bytes| {
        let target = catalog::open(runtime, &dir.path().join(name))?
            .commands(STABLE_COMMANDS)
            .map_err(plan::Error::Client)?;
        let memory = cartel_sqlite::Memory {
            sqlite_bytes,
            ..MEMORY
        };
        plan::Plan::<Stable>::try_new(target, LIMITS, memory)
    };
    database("business.db", common::MEMORY.sqlite_bytes)?
        .try_run(|driver, mut business| {
            runtime::raw::with_allocator(&mut business, |business| {
                database("ledger.db", SQLITE_BYTES)?
                    .try_run(|driver, mut ledger| {
                        // SAFETY: the request exceeds this leaf's entire arena.
                        runtime::raw::with_allocator(&mut ledger, |_| unsafe {
                            assert!(
                                libsqlite3_sys::sqlite3_malloc64(SQLITE_BYTES as u64).is_null()
                            );
                        });
                        fibers::TEST
                            .try_run(driver, Stable::INSERT.execute(&mut ledger, (2_i64, ())))
                            .map_err(plan::Error::Run)?
                            .map_err(plan::Error::Call)?;
                        Ok(())
                    })
                    .expect("ledger cleanup")?;
                // SAFETY: the restored business arena owns this block until its matching free.
                unsafe {
                    let block = libsqlite3_sys::sqlite3_malloc64(SQLITE_BYTES as u64);
                    assert!(!block.is_null(), "business allocator restored");
                    libsqlite3_sys::sqlite3_free(block);
                }
                let rows = fibers::TEST
                    .try_run(driver, Stable::COUNT.fetch_one::<i64, _>(business, ()))
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                assert_eq!(rows, 1, "the ledger insert stays in ledger.db");
                Ok(())
            })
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
                        for rows in [16_i64, 256, 16] {
                            let result = HeapDatabase::GROW.fetch_one::<i64, _>(&mut database, (rows, ())).await;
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
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
    );
    result.expect("growing allocation cleanup scope")
}

fn column_reset_recovery(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_run(
        |driver, mut database| {
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        HeapDatabase::INSERT_SMALL.execute(&mut database, ()).await?;
                        let mut txn = database.transaction().await?;
                        let result = HeapDatabase::MATERIALIZE.fetch_one::<i64, _>(&mut txn, ()).await;
                        assert!(
                            matches!(&result, Err(Error::Sqlite {
                                action: Action::ColumnBlob, code,
                            }) if code.primary() == 7),
                            "blob materialization: {result:?}"
                        );
                        let result = HeapDatabase::CHECK.fetch_one::<i64, _>(&mut txn, ()).await;
                        assert!(
                            matches!(&result, Err(Error::TransactionAborted {
                                action: Action::Reset, code,
                            }) if code.primary() == 7),
                            "aborted transaction: {result:?}"
                        );
                        drop(txn);
                        let result = HeapDatabase::CHECK.fetch_one::<i64, _>(&mut database, ()).await;
                        assert!(
                            matches!(&result, Err(Error::Sqlite {
                                action: Action::Reset, code,
                            }) if code.primary() == 7),
                            "deferred reset: {result:?}"
                        );
                        let value = HeapDatabase::CHECK.fetch_one::<i64, _>(&mut database, ()).await?;
                        assert_eq!(value, 1);
                        Ok::<(), Error>(())
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
    );
    result.expect("column failure cleanup scope")
}

fn failed_query_keeps_reset(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_app(
        |driver| {
            let mut database = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        HeapDatabase::INSERT_SMALL.execute(&mut database, ()).await?;
                        let mut txn = database.transaction().await?;
                        let value = HeapDatabase::MATERIALIZE.fetch_one::<i64, _>(&mut txn, ()).await?;
                        Ok::<_, Error>(value)
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        assert_reclaimed,
        |result| {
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
        },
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
                fibers::TEST
                    .try_run(
                        driver,
                        HeapDatabase::INSERT_SMALL.execute(&mut conn, ()),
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
                            let mut txn = conn.transaction().await?;
                            let result = HeapDatabase::LOCAL_BLOB.fetch_one::<i64, _>(&mut txn, ()).await;
                            assert!(
                                matches!(&result, Err(Error::Sqlite {
                                    action: Action::ColumnBlob, code,
                                }) if code.primary() == 7),
                                "local materialization: {result:?}"
                            );
                            drop(txn);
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
                let result = fibers::TEST
                    .try_run(
                        driver,
                        HeapDatabase::CHECK.fetch_one::<i64, _>(&mut conn, ()),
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
                        HeapDatabase::CHECK.fetch_one::<i64, _>(&mut conn, ()),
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
                        HeapDatabase::CHECK.fetch_one::<i64, _>(&mut conn, ()),
                    )
                    .map_err(plan::Error::Run)?;
                assert!(matches!(result, Err(Error::ConnectionPoisoned)));
                limited = true;
                break;
            }
            assert!(limited, "cleanup progress limit was not reached");
            Ok(())
        },
        assert_reclaimed,
        |result| result.expect("SQLite scope"),
    );
    result.expect("reset and cleanup scope")
}

fn heaps_are_isolated(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (LIMITS, MEMORY);
    let healthy = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?;
    let layout = healthy.layout();
    let result = healthy.try_run(|driver, mut database| {
        let (main, worker) = lifecycle::Main::try_pair().expect("worker lifecycle");
        let ((observed, stopped), ()) = thread::raw::scope(
            move || {
                let outcome = worker.run(|source| {
                    let storage = open(runtime)?
                        .plan::<HeapDatabase>(limits, memory)
                        .map_err(plan::Error::Plan)?;
                    let mut attempt = creation::Attempt::new();
                    let mut teardown = domain::Teardown::default();
                    let result = source.try_build(&mut attempt, layout).map(|generation| {
                        executor::try_enter(
                            generation,
                            &mut teardown,
                            storage,
                            scope::Run::new::<runtime::Layout<'_, HeapDatabase>, _, _>(|stage, mut session| {
                                let mut cleanup = open::Completion::new();
                                let installed = session
                                    .drive(stage.pinned().install(&mut cleanup))
                                    .map_err(plan::Failure::Boot)
                                    .and_then(|result| result.map_err(plan::Failure::Install))
                                    .expect("full SQLite installation");
                                let mut blocks = Vec::new();
                                let mut complete = session::Completion::new();
                                let output = session.with_app(&mut complete, installed, |mut app| {
                                    let mut database = app.root_client().expect("full SQLite client");
                                    runtime::raw::with_allocator(&mut database, |_| {
                                        for shift in (0..=SQLITE_BYTES.ilog2()).rev() {
                                            // SAFETY: each block stays on this worker until its matching free.
                                            while let Some(block) = NonNull::new(unsafe {
                                                libsqlite3_sys::sqlite3_malloc64(1_u64 << shift)
                                            }) {
                                                blocks.push(block);
                                            }
                                        }
                                    });
                                    let exhausted = fibers::TEST.try_run(
                                        &mut app,
                                        HeapDatabase::INSERT_PAYLOAD.execute(&mut database, ()),
                                    );
                                    let stopped = app.run_for(Duration::from_secs(5)).map(|_| ());
                                    drop(database);
                                    (exhausted, stopped)
                                });
                                for block in blocks {
                                    // SAFETY: each receipt is freed once on its original worker,
                                    // while the owning State remains inside this callback.
                                    unsafe { libsqlite3_sys::sqlite3_free(block.as_ptr()) };
                                }
                                let (exhausted, stopped) = output.expect("full SQLite session");
                                assert!(
                                    matches!(exhausted, Ok(Err(Error::Sqlite { code, .. }))
                                    if code.primary() == 7),
                                    "expected SQLite allocation failure"
                                );
                                stopped.expect("full worker shutdown");
                                cleanup.take().expect("full SQLite cleanup");
                            }),
                            assert_reclaimed,
                        )
                    });
                    if !matches!(&result, Ok(Ok(()))) {
                        panic!(
                            "full SQLite scope: {:?}",
                            result
                                .as_ref()
                                .map(|result| result
                                    .as_ref()
                                    .map_err(|error| error.cause().map_storage(|error| &error.cause)))
                                .map_err(|error| error.kind())
                        );
                    }
                    Ok::<(), plan::Error>(())
                });
                assert!(
                    matches!(&outcome, lifecycle::Outcome::Done(())),
                    "SQLite worker: {outcome:?}"
                );
            },
            process::STACK,
            |join| {
                let result = main.run(Duration::from_secs(5), || {
                    fibers::TEST
                        .try_run(
                            driver,
                            HeapDatabase::GROW.fetch_one::<i64, _>(&mut database, (1_i64, ())),
                        )
                        .map_err(plan::Error::Run)?
                        .map_err(plan::Error::Call)
                });
                (result, join.finish())
            },
        )
        .expect("SQLite worker start and join");
        stopped.expect("SQLite worker stop");
        assert_eq!(observed.expect("SQLite worker readiness")?, 1024);
        Ok(())
    });
    result.expect("healthy SQLite scope failed")?;
    let result = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?
        .try_count(HeapDatabase::CHECK);
    assert_eq!(result.expect("events SQLite scope failed")?, 1);
    Ok(())
}
