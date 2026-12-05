use crate::common::{
    Shutdown,
    database::Db,
    plan::{self, late},
};
use cartel_sqlite::{
    Command, First, Value, open,
    runtime::{self, Runtime},
};
use dope_core::driver::{Driver, life::domain};
use dope_core::executor::{
    drive::{self, clock},
    session::{Completed, Session},
    task::Task,
};
use dope_test::fibers;
use std::{cell, mem, pin};

pub mod common;

#[test]
fn transactions() -> Result<(), plan::Error> {
    // SAFETY: initialization excludes other SQLite calls; this binary preserves native custody.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    transaction_queries(runtime)?;
    unpolled_restore(runtime)?;
    shutdown_drains_scope(runtime)?;
    cleanup_stays_failed(runtime)?;
    forgotten_client_drains(runtime)?;
    tail_transaction_drains(runtime)
}

fn transaction_queries(runtime: Runtime) -> Result<(), plan::Error> {
    plan::Plan::try_schema(runtime)?.try_run(|driver, mut conn| {
        fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
            let (mut native, mut arena) = conn.split();
            let mut tx = native.transaction().await?;
            assert_eq!(Db::USER_NAME.run::<First<String>, _>(&mut tx, arena.reborrow(), (1_i64, ())).await?, "alice");
            Db::RENAME_USER.run::<Command, _>(&mut tx, (), (1_i64, ("TX-renamed", ()))).await?;
            assert_eq!(Db::USER_NAME.run::<First<String>, _>(&mut tx, arena.reborrow(), (1_i64, ())).await?, "TX-renamed");
            tx.rollback().await?;
            assert_eq!(Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (1_i64, ())).await?, "alice");
            let mut tx = native.transaction().await?;
            Db::RENAME_USER.run::<Command, _>(&mut tx, (), (1_i64, ("committed", ()))).await?;
            tx.commit().await?;
            assert_eq!(Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (1_i64, ())).await?, "committed");
            Ok::<(), cartel_sqlite::Error>(())
        }))
    },
        |native| native.expect("native runtime"),
    ).expect("SQLite integration scope")
}

fn unpolled_restore(runtime: Runtime) -> Result<(), plan::Error> {
    plan::Plan::try_schema(runtime)?.try_run(|driver, mut conn| {
        fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
            let (mut native, mut arena) = conn.split();
            for commit in [false, true] {
                let mut tx = native.transaction().await?;
                Db::RENAME_USER.run::<Command, _>(&mut tx, (), (1_i64, ("cancelled", ()))).await?;
                if commit { drop(tx.commit()); } else { drop(tx.rollback()); }
                assert_eq!(Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (1_i64, ())).await?, "alice");
            }
            Ok::<(), cartel_sqlite::Error>(())
        }))
    },
        |native| native.expect("native runtime"),
    ).expect("SQLite integration scope")
}

fn shutdown_drains_scope(runtime: Runtime) -> Result<(), plan::Error> {
    plan::Plan::try_schema(runtime)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = conn.split();
                        let mut tx = native.transaction().await?;
                        Db::RENAME_USER.run::<Command, _>(&mut tx, (), (1_i64, ("uncommitted", ()))).await?;
                        drop(tx);
                        Ok::<(), cartel_sqlite::Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite integration scope")
}

fn cleanup_stays_failed(runtime: Runtime) -> Result<(), plan::Error> {
    plan::Plan::try_schema(runtime)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
            let (mut native, mut arena) = conn.split();
            let mut tx = native.transaction().await?;
            fibers::Yield::new().await;
            let scan = Db::ROWS_OVER_LIMIT.run::<Value<i64>, _>(&mut tx, (), ());
            let mut task = Task::new(scan);
            assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
            mem::forget(task);
            drop(tx);
            assert!(matches!(
                Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (1_i64, ())).await,
                Err(cartel_sqlite::Error::ReentrantQuery)
            ));
            assert!(matches!(
                Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (1_i64, ())).await,
                Err(cartel_sqlite::Error::ConnectionPoisoned)
            ));
            Ok::<(), cartel_sqlite::Error>(())
        }))
            },
            |native| native.expect("native runtime"),
        )
        .expect("SQLite terminal cleanup installation")
}

fn forgotten_client_drains(runtime: Runtime) -> Result<(), plan::Error> {
    let result = plan::Plan::try_schema(runtime)?.try_app(
        |driver| {
            let mut conn = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = conn.split();
                        let mut tx = native.transaction().await?;
                        fibers::Yield::new().await;
                        let scan = Db::ROWS_OVER_LIMIT.run::<Value<i64>, _>(&mut tx, (), ());
                        let mut task = Task::new(scan);
                        assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
                        mem::forget(task);
                        drop(tx);
                        drop(native);
                        mem::forget(conn);
                        Ok::<(), cartel_sqlite::Error>(())
                    }),
                )
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        &mut Shutdown,
        |native| native.expect("native runtime"),
    );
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
    Ok(())
}

fn tail_transaction_drains(runtime: Runtime) -> Result<(), plan::Error> {
    let (layout, config) = plan::Plan::try_schema(runtime)?.into_parts();
    let entered = cell::Cell::new(false);
    let driver = match Driver::try_new(config) {
        Ok(driver) => driver,
        Err(error) => panic!("tail driver creation: {:?}", error.kind()),
    };
    let mut report = Shutdown;
    let result = domain::Generation::new(driver).try_run(
        layout,
        &entered,
        |entered, storage, core| {
            let mut cleanup = open::Completion::new();
            let live = core.drive(storage.pinned().install(&mut cleanup))
                .map_err(plan::Failure::Boot)
                .and_then(|result| result.map_err(plan::Failure::Install))
                .expect("tail database installation");
            let (output, ()) = Session::lend(core, live, |core, head| {
                let mut conn = match head.root_client() {
                    Ok(conn) => conn,
                    Err(error) => return (Completed::reject(core, head, error), ()),
                };
                let done = match Session::admit(core, head, None) {
                    Ok(scope) => {
                        let waiting = dope_fiber::fiber!('_ => async move {
                            let (mut native, _) = conn.split();
                            let mut tx = native.transaction().await?;
                            fibers::Yield::new().await;
                            let scan = Db::ROWS_OVER_LIMIT.run::<Value<i64>, _>(&mut tx, (), ());
                            let mut task = Task::new(scan);
                            assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
                            mem::forget(task);
                            entered.set(true);
                            late::Wait.await;
                            drop(tx);
                            Ok::<(), cartel_sqlite::Error>(())
                        });
                        scope.with_app::<clock::Wall, _, _, _, drive::Error>(late::Held::new(Box::pin(Task::new(waiting))), clock::Wall, |app| {
                            let mut task = app.inspect().tail().task.borrow_mut().take()
                                .expect("tail task owner");
                            let pending = &mut task;
                            let result = fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                                while !entered.get() {
                                    assert!(fibers::TEST.poll_once(pending.as_mut()).await.is_none());
                                }
                            }));
                            assert!(app.inspect().tail().task.replace(Some(task)).is_none());
                            result
                        })
                    }
                    Err(done) => done,
                };
                (done, ())
            });
            output.expect("tail application scope").expect("tail reaches its active transaction");
            assert!(entered.get());
            assert!(matches!(cleanup.take(), Err((cartel_sqlite::Error::ReentrantQuery, None))));
        },
        &mut report,
    );
    assert!(result.is_ok(), "tail driver scope");
    Ok(())
}
