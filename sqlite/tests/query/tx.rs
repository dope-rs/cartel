use crate::common::{
    Probe as _, Sealed as _, Shutdown,
    plan::{
        self,
        late::{self, Db},
    },
};
use cartel_sqlite::{First, open, runtime::Runtime};
use dope_core::executor::{
    drive,
    session::{Completed, Install, PROPAGATE},
};
use dope_fiber::{fiber, task::Task};
use dope_test::turn;
use std::{cell, mem};

#[test]
fn transactions() -> Result<(), plan::Error> {
    if !crate::Child::try_run("query::tx::transactions").expect("child") {
        return Ok(());
    }
    let runtime = Runtime::setup(&[])?;
    cleanup_stays_failed(runtime)?;
    tail_transaction_drains(runtime)
}

fn cleanup_stays_failed(runtime: Runtime) -> Result<(), plan::Error> {
    for forget in [false, true] {
        let (result, cleanup) = plan::Plan::try_schema(runtime)?.observe(
            |driver| {
                let mut conn = driver.root_client()?;
                turn::TEST.try_run(driver, fiber!('_ => async move {
                        let mut tx = conn.transaction().await?;
                        late::leak_scan(&mut tx).await;
                        drop(tx);
                        if forget {
                            mem::forget(conn);
                        } else {
                            let (native, mut arena) = conn.split();
                            assert!(matches!(
                                Db::USER_NAME.run::<First<String>, _>(&native, arena.reborrow(), (1_i64, ())).await,
                                Err(cartel_sqlite::Error::ReentrantQuery)
                            ));
                            assert!(matches!(
                                Db::USER_NAME.run::<First<String>, _>(&native, arena.reborrow(), (1_i64, ())).await,
                                Err(cartel_sqlite::Error::ConnectionPoisoned)
                            ));
                        }
                        Ok::<(), cartel_sqlite::Error>(())
                })).map_err(plan::Error::Run)?.map_err(plan::Error::Call)
            },
            &mut Shutdown,
        )?;
        result.expect("SQLite transaction scope")?;
        if forget {
            assert!(
                matches!(
                    cleanup,
                    Err(open::Failure::Cleanup(
                        cartel_sqlite::Error::ReentrantQuery,
                        None
                    ))
                ),
                "{cleanup:?}"
            );
        } else {
            cleanup.expect("observed transaction failure");
        }
    }
    Ok(())
}

fn tail_transaction_drains(runtime: Runtime) -> Result<(), plan::Error> {
    let entered = &cell::Cell::new(false);
    plan::Plan::try_schema(runtime)?
        .stored(|storage, core| {
            let mut cleanup = open::Completion::new();
            let live = core
                .drive(storage.pinned().install(&mut cleanup))
                .expect("tail driver")
                .expect("tail database installation");
            let (output, ()) = PROPAGATE.lend(core, live, |core, head| {
                let mut conn = match head.root_client() {
                    Ok(conn) => conn,
                    Err(error) => return (Completed::reject(core, head, error), ()),
                };
                let done = match Install::admit(core, head, ()) {
                    Ok(scope) => {
                        let waiting = fiber!('_ => async move {
                            let mut tx = conn.transaction().await?;
                            late::leak_scan(&mut tx).await;
                            entered.set(true);
                            late::Wait.await;
                            drop(tx);
                            Ok::<(), cartel_sqlite::Error>(())
                        });
                        let held = cell::Cell::new(None);
                        let done =
                            scope.with_app::<_, _, _, drive::Error>(late::Held(&held), |app| {
                                let mut task = Box::pin(Task::new(waiting));
                                let pending = &mut task;
                                let result = turn::TEST.try_run(app, fiber!('_ => async move {
                                while !entered.get() {
                                    assert!(turn::TEST.poll_once(pending.as_mut()).await.is_none());
                                }
                            }));
                                assert!(held.replace(Some(task)).is_none());
                                result
                            });
                        assert!(held.take().is_none());
                        done
                    }
                    Err(done) => done,
                };
                (done, ())
            });
            output
                .expect("tail application scope")
                .expect("tail reaches its active transaction");
            assert!(entered.get());
            assert!(matches!(
                cleanup.take(),
                Err(open::Failure::Cleanup(
                    cartel_sqlite::Error::ReentrantQuery,
                    None
                ))
            ));
        })
        .expect("tail driver scope");
    Ok(())
}
