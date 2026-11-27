use crate::common::plan::{self, late};
use crate::{
    common::database::IntegrationDatabase, common::query::dispatch::user_by_id,
    common::query::mutation::rename_user,
};
use cartel_sqlite::{
    open,
    runtime::{self, Runtime},
};
use common::{assert_reclaimed, schema};
use dope_core::driver::{ settings};
use dope_manifold::timing::Throughput;
use dope_core::executor::session;
use dope_test::{fibers, scope};
use std::{cell, mem, ops, pin};

pub mod common;

#[test]
fn transactions() -> Result<(), plan::Error> {
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker while the installed hooks can run.
    // SAFETY: initialization excludes other SQLite calls; this binary preserves native custody.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    transaction_queries(runtime)?;
    released_work_applies(runtime)?;
    scopes_restore_owner(runtime)?;
    unpolled_restore(runtime)?;
    savepoints_retire_order(runtime)?;
    shutdown_drains_scope(runtime)?;
    cleanup_stays_failed(runtime)?;
    forgotten_client_drains(runtime)?;
    tail_transaction_drains(runtime)
}

fn transaction_queries(runtime: Runtime) -> Result<(), plan::Error> {
    schema::run(runtime, |driver, mut conn| {
        fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                let mut tx = conn.transaction().await?;
                let u = user_by_id(&mut tx, 1).await?;
                ::core::assert_eq!(u.name, "alice");
                rename_user(&mut tx, 1, "TX-renamed").await?;
                let u2 = user_by_id(&mut tx, 1).await?;
                ::core::assert_eq!(u2.name, "TX-renamed");
                tx.rollback().await?;
                let u3 = user_by_id(&mut conn, 1).await?;
                ::core::assert_eq!(u3.name, "alice");

                Ok::<(), cartel_sqlite::Error>(())
            }),
        )
    })
}

fn released_work_applies(runtime: Runtime) -> Result<(), plan::Error> {
    schema::run(runtime, |driver, mut conn| {
        fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                let mut tx = conn.transaction().await?;
                rename_user(&mut tx, 1, "outer").await?;

                drop(tx.savepoint().await?);
                let mut save = tx.savepoint().await?;
                rename_user(&mut save, 2, "released").await?;

                let mut nested = save.savepoint().await?;
                let error = (nested.savepoint().await)
                    .err()
                    .expect("save exceeded its nesting capacity");
                assert!(matches!(
                    error,
                    cartel_sqlite::Error::Savepoints {
                        required: 3,
                        available: 2
                    }
                ));
                rename_user(&mut nested, 3, "rolled-back").await?;
                nested.rollback().await?;
                ::core::assert_eq!(user_by_id(&mut nested, 3).await?.name, "carol");
                nested.commit().await?;

                ::core::assert_eq!(user_by_id(&mut save, 2).await?.name, "released");
                save.commit().await?;
                tx.commit().await?;

                ::core::assert_eq!(user_by_id(&mut conn, 1).await?.name, "outer");
                ::core::assert_eq!(user_by_id(&mut conn, 2).await?.name, "released");
                ::core::assert_eq!(user_by_id(&mut conn, 3).await?.name, "carol");

                for forgotten in [false, true] {
                    for (rollback, commit) in [(false, true), (true, true), (false, false)] {
                        let mut tx = conn.transaction().await?;
                        rename_user(&mut tx, 1, "parent").await?;
                        rename_user(&mut tx, 2, "parent").await?;
                        let mut outer = tx.savepoint().await?;
                        rename_user(&mut outer, 1, "outer").await?;
                        let mut inner = outer.savepoint().await?;
                        rename_user(&mut inner, 2, "inner").await?;
                        if forgotten {
                            mem::forget(inner);
                        } else {
                            drop(inner);
                        }
                        if rollback {
                            outer.rollback().await?;
                        }
                        if commit {
                            outer.commit().await?;
                        } else {
                            drop(outer);
                        }
                        let mut last = tx.savepoint().await?;
                        last.savepoint().await?.commit().await?;
                        last.commit().await?;
                        tx.commit().await?;

                        let kept = commit && !rollback;
                        assert_eq!(user_by_id(&mut conn, 1).await?.name, if kept { "outer" } else { "parent" });
                        assert_eq!(user_by_id(&mut conn, 2).await?.name, if kept && forgotten { "inner" } else { "parent" });
                    }
                }

                Ok::<(), cartel_sqlite::Error>(())
            }),
        )
    })
}

fn scopes_restore_owner(runtime: Runtime) -> Result<(), plan::Error> {
    let (mut limits, memory) = (schema::LIMITS, schema::MEMORY);
    limits.savepoints = 1;
    let plan = plan::Plan::<IntegrationDatabase>::try_new(schema::open(runtime)?, limits, memory)?;
    let result = plan.try_run(|driver, mut conn| {
        fibers::TEST
            .try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    {
                        let mut tx = conn.transaction().await?;
                        {
                            let mut save = tx.savepoint().await?;
                            rename_user(&mut save, 1, "save").await?;
                        }

                        let mut replacement = tx.savepoint().await?;
                        ::core::assert_eq!(user_by_id(&mut replacement, 1).await?.name, "alice");
                        replacement.commit().await?;
                        rename_user(&mut tx, 2, "tx").await?;
                    }

                    ::core::assert_eq!(user_by_id(&mut conn, 1).await?.name, "alice");
                    ::core::assert_eq!(user_by_id(&mut conn, 2).await?.name, "bob");
                    Ok::<(), cartel_sqlite::Error>(())
                }),
            )
            .map_err(plan::Error::Run)?
            .map_err(plan::Error::Call)
    });
    result.expect("SQLite integration scope")
}

fn unpolled_restore(runtime: Runtime) -> Result<(), plan::Error> {
    schema::run(runtime, |driver, mut conn| {
        fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                for commit in [false, true] {
                    let mut tx = conn.transaction().await?;
                    rename_user(&mut tx, 1, "cancelled").await?;
                    if commit {
                        drop(tx.commit());
                    } else {
                        drop(tx.rollback());
                    }
                    ::core::assert_eq!(user_by_id(&mut conn, 1).await?.name, "alice");
                }

                let mut tx = conn.transaction().await?;
                drop(tx.savepoint());
                ::core::assert_eq!(user_by_id(&mut tx, 2).await?.name, "bob");

                let mut save = tx.savepoint().await?;
                rename_user(&mut save, 2, "release").await?;
                drop(save.commit());
                ::core::assert_eq!(user_by_id(&mut tx, 2).await?.name, "bob");
                tx.rollback().await?;

                Ok::<(), cartel_sqlite::Error>(())
            }),
        )
    })
}

fn savepoints_retire_order(runtime: Runtime) -> Result<(), plan::Error> {
    schema::run(runtime, |driver, mut conn| {
        fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                {
                    let mut tx = conn.transaction().await?;
                    {
                        let mut outer = tx.savepoint().await?;
                        rename_user(&mut outer, 1, "outer").await?;
                        {
                            let mut inner = outer.savepoint().await?;
                            rename_user(&mut inner, 2, "inner").await?;
                        }
                    }

                    ::core::assert_eq!(user_by_id(&mut tx, 1).await?.name, "alice");
                    ::core::assert_eq!(user_by_id(&mut tx, 2).await?.name, "bob");
                }

                ::core::assert_eq!(user_by_id(&mut conn, 1).await?.name, "alice");
                ::core::assert_eq!(user_by_id(&mut conn, 2).await?.name, "bob");

                Ok::<(), cartel_sqlite::Error>(())
            }),
        )
    })
}

fn shutdown_drains_scope(runtime: Runtime) -> Result<(), plan::Error> {
    schema::run(runtime, |driver, mut conn| {
        fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                {
                    let mut tx = conn.transaction().await?;
                    rename_user(&mut tx, 1, "uncommitted").await?;
                }

                Ok::<(), cartel_sqlite::Error>(())
            }),
        )
    })
}

fn cleanup_stays_failed(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (schema::LIMITS, schema::MEMORY);
    let plan = plan::Plan::<IntegrationDatabase>::try_new(schema::open(runtime)?, limits, memory)?;
    let result = plan.try_run(|driver, mut conn| {
        fibers::TEST
            .try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let mut tx = conn.transaction().await?;
                    let mut outer = tx.savepoint().await?;
                    let mut inner = outer.savepoint().await?;
                    fibers::Yield::new().await;

                    let seen = cell::Cell::new(false);
                    let scan = IntegrationDatabase::ROWS_OVER_LIMIT.stream::<i64, _>(&mut inner, (), |_| {
                            seen.set(true);
                            ops::ControlFlow::Continue(())
                        });
                    let mut task = dope_fiber::abi::Task::new(scan);
                    assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
                    assert!(seen.get());
                    mem::forget(task);
                    drop(inner);

                    assert!(matches!(
                        user_by_id(&mut outer, 1).await,
                        Err(cartel_sqlite::Error::ReentrantQuery)
                    ));
                    drop(outer);
                    assert!(matches!(
                        user_by_id(&mut tx, 1).await,
                        Err(cartel_sqlite::Error::ConnectionPoisoned)
                    ));
                    drop(tx);
                    assert!(matches!(
                        user_by_id(&mut conn, 1).await,
                        Err(cartel_sqlite::Error::ConnectionPoisoned)
                    ));
                    Ok::<(), cartel_sqlite::Error>(())
                }),
            )
            .map_err(plan::Error::Run)?
            .map_err(plan::Error::Call)
    });
    result.expect("SQLite terminal cleanup installation")
}

fn forgotten_client_drains(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (schema::LIMITS, schema::MEMORY);
    let plan = plan::Plan::<IntegrationDatabase>::try_new(schema::open(runtime)?, limits, memory)?;
    plan.try_app(
        |driver| {
            let mut conn = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let mut tx = conn.transaction().await?;
                        fibers::Yield::new().await;
                        let seen = cell::Cell::new(false);
                        let scan = IntegrationDatabase::ROWS_OVER_LIMIT.stream::<i64, _>(&mut tx, (), |_| {
                                seen.set(true);
                                ops::ControlFlow::Continue(())
                            });
                        let mut task = dope_fiber::abi::Task::new(scan);
                        assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
                        assert!(seen.get());
                        mem::forget(task);
                        drop(tx);
                        mem::forget(conn);
                        Ok::<(), cartel_sqlite::Error>(())
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        assert_reclaimed,
        |result| {
            assert!(
                matches!(
                    result,
                    Err(plan::Cause::Cleanup {
                        output: Ok(Ok(Ok(()))),
                        first: cartel_sqlite::Error::ReentrantQuery,
                        second: None,
                    })
                ),
                "forgotten connection cleanup: {result:?}"
            );
        },
    );
    Ok(())
}

fn tail_transaction_drains(runtime: Runtime) -> Result<(), plan::Error> {
    let (limits, memory) = (schema::LIMITS, schema::MEMORY);
    let layout = schema::open(runtime)?
        .plan::<IntegrationDatabase>(limits, memory)
        .map_err(plan::Error::Plan)?;
    let entered = cell::Cell::new(false);
    let config = settings::claim::Needs::from_tree(&layout)
        .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
        .map_err(plan::Error::Claim)?;
    scope::Driver::new(config).try_run(
        layout,
        scope::Run::new::<runtime::Layout<'_, IntegrationDatabase>, (), _>(|stage, mut session| {
            let mut cleanup = open::Completion::new();
            let mut complete = session::Completion::new();
            let installed = session
                .drive(stage.pinned().install(&mut cleanup))
                .map_err(plan::Failure::Boot)
                .and_then(|result| result.map_err(plan::Failure::Install))
                .expect("tail database installation");
            let (output, ()) = session.with_provider(&mut complete, installed, |scope| {
                let conn = match scope.root_client() {
                    Ok(conn) => conn,
                    Err(error) => return (scope.reject(error), ()),
                };
                let completed = match scope.admit(None) {
                    Ok(scope) => {
                        scope.with_app(late::Held::new(conn), |app| late::run(&entered, app))
                    }
                    Err(scope) => scope.complete(),
                };
                (completed, ())
            });
            output
                .expect("tail application scope")
                .expect("tail reaches its active transaction");
            assert!(entered.get());
            assert!(matches!(
                cleanup.take(),
                Err((cartel_sqlite::Error::ReentrantQuery, None))
            ));
        }),
        assert_reclaimed,
        |result| assert!(result.is_ok(), "tail driver scope"),
    );
    Ok(())
}
