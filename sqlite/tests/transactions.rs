use crate::common::{
    Shutdown,
    plan::{
        self,
        late::{self, Db},
    },
};
use cartel_sqlite::{
    First, open,
    runtime::{self, Runtime},
};
use dope_core::executor::{
    Build as _, drive,
    session::{Completed, PROPAGATE, Session},
    task::Task,
};
use dope_fiber::{dope, fiber};
use dope_test::fibers;
use std::{cell, mem};

pub mod common;

#[test]
fn transactions() -> Result<(), plan::Error> {
    // SAFETY: initialization excludes other SQLite calls; this binary preserves native custody.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    cleanup_stays_failed(runtime)?;
    tail_transaction_drains(runtime)
}

fn cleanup_stays_failed(runtime: Runtime) -> Result<(), plan::Error> {
    for forget in [false, true] {
        let (result, cleanup) = plan::Plan::try_schema(runtime)?.observe(
            |driver| {
                let mut conn = driver.root_client()?;
                fibers::TEST.try_run(driver, fiber!('_ => async move {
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
        );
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
    let (layout, config) = plan::Plan::try_schema(runtime)?.into_parts();
    let entered = cell::Cell::new(false);
    let mut report = Shutdown;
    ().run(
        config,
        layout,
        &entered,
        &mut report,
        |entered, storage, core| {
            let mut cleanup = open::Completion::new();
            let live = core.drive(storage.pinned().install(&mut cleanup))
                .expect("tail driver").expect("tail database installation");
            let (output, ()) = PROPAGATE.lend(core, live, |core, head| {
                let mut conn = match head.root_client() {
                    Ok(conn) => conn,
                    Err(error) => return (Completed::reject(core, head, error), ()),
                };
                let done = match Session::admit(core, head, ()) {
                    Ok(scope) => {
                        let waiting = fiber!('_ => async move {
                            let mut tx = conn.transaction().await?;
                            late::leak_scan(&mut tx).await;
                            entered.set(true);
                            late::Wait.await;
                            drop(tx);
                            Ok::<(), cartel_sqlite::Error>(())
                        });
                        let tail = late::Held { task: cell::Cell::new(None) };
                        scope.with_app::<_, _, _, drive::Error>(tail, |app| {
                            let mut task = Box::pin(Task::new(waiting));
                            let pending = &mut task;
                            let result = fibers::TEST.try_run(app, fiber!('_ => async move {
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
            assert!(matches!(cleanup.take(), Err(open::Failure::Cleanup(cartel_sqlite::Error::ReentrantQuery, None))));
        },
        |result| result.expect("tail driver scope"),
    );
    Ok(())
}
