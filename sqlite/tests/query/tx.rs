use crate::common::{
    Probe as _, Shutdown,
    plan::{
        self,
        late::{self, Db},
    },
    sealed,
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
fn drains_tail() -> Result<(), plan::Error> {
    if !crate::Child::try_run("query::tx::drains_tail").expect("child") {
        return Ok(());
    }
    let rt = sealed::try_setup(&[])?;
    cleanup_stays_failed(rt)?;
    tail_transaction_drains(rt)
}

fn cleanup_stays_failed(rt: Runtime) -> Result<(), plan::Error> {
    for forget in [false, true] {
        let (result, cleanup) = plan::Plan::try_schema(rt)?.observe(
            |drv| {
                let mut conn = drv.root_client()?;
                turn::TEST.try_run(drv, fiber!('_ => async move {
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

fn tail_transaction_drains(rt: Runtime) -> Result<(), plan::Error> {
    let entered = &cell::Cell::new(false);
    plan::Plan::try_schema(rt)?
        .stored(|storage, core| {
            let mut cleanup = open::Completion::new();
            let live = core
                .drive(storage.pinned().install(&mut cleanup))
                .expect("tail driver")
                .expect("tail database installation");
            let (out, ()) = PROPAGATE.lend(core, live, |core, head| {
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
            out.expect("tail application scope")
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
