use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::sql::Cursor as _;
use cartel_sqlite::{
    Action, Command, Error, Limits, RequestPhase, TransactionBehavior, Value, Work,
};
use common::{MEMORY, engine::contend::*};
use dope_core::{driver::settings::demands::slots::Slots, executor::task::Task};
use dope_fiber::{dope, fiber};
use dope_test::fibers;
use std::{
    mem,
    pin::{Pin, pin},
    time::Duration,
};

pub mod common;

#[test]
fn contention() -> Result<(), plan::Error> {
    // SAFETY: this test installs SQLite once; both native owners remain on this worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    timer_matches_delay(runtime)?;
    busy_failure_is_causal(runtime)?;
    zero_delay_yields(runtime)
}

fn timer_matches_delay(runtime: Runtime) -> Result<(), plan::Error> {
    let mut budget = LIMITS.work.call;
    budget.busy.interval = Duration::ZERO;
    for (work, timers) in [
        (Work::uniform(budget), Slots::ZERO),
        (
            Work {
                open: budget,
                ..LIMITS.work
            },
            Slots::fixed::<1>(),
        ),
    ] {
        let limits = Limits { work, ..LIMITS };
        let ready = plan::Plan::<Db>::try_with(runtime.memory(), limits, MEMORY, Slots::ZERO)?;
        assert_eq!(ready.layout().schedule().timers(), timers);
    }
    Ok(())
}

fn busy_failure_is_causal(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-sqlite-contention")?;
    let [peer, main] = plan::Plan::try_pair(runtime, dir.path(), LIMITS, Slots::fixed::<2>())?;
    peer.try_run("peer installation", |peerloop, mut peer| {
        main.try_run("contending installation", |driver, mut conn| {
            let client = &mut peer;
            let reader = fibers::TEST
                .try_run(
                    peerloop,
                    fiber!('_ => async move {
                        Db::INSERT_ITEM.run::<Command, _>(client, (), (1_i64, ())).await?;
                        let tx = client.transaction().await?;
                        assert_eq!(Db::COUNT_ITEMS.run::<Value<i64>, _>(&tx, (), ()).await?, 1);
                        Ok::<_, Error>(tx)
                    }),
                )?
                .expect("seed and acquire read lock");
            let client = &mut conn;
            let writer = fibers::TEST.try_run(driver, fiber!('_ => async move {
                let mut write = Db::INSERT_RETURNING.cursor::<i64, _>(client, (2_i64, ()));
                assert_eq!(write.next().await?, Some(2));
                let write = write.finish().await;
                assert!(matches!(write, Err(Error::Busy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY), "{write:?}");
                let exclusive = TransactionBehavior::Exclusive.begin(client).await.err();
                assert!(matches!(exclusive, Some(Error::RequestTimeout { action: Action::Step, elapsed, code })
                    if elapsed.phase() == RequestPhase::Contention && code.primary() == libsqlite3_sys::SQLITE_BUSY), "{exclusive:?}");
                TransactionBehavior::Immediate.begin(client).await
            }))?.expect("reserve a writer alongside the reader");
            fibers::TEST.try_run(peerloop, fiber!('_ => async move {
                for failure in [
                    Db::INSERT_ITEM.run::<Command, _>(&reader, (), (4_i64, ())).await.err(),
                    Db::COUNT_ITEMS.run::<Value<i64>, _>(&reader, (), ()).await.err(),
                ] {
                    assert!(matches!(failure, Some(Error::TransactionBusy { action: Action::Step, code })
                        if code.primary() == libsqlite3_sys::SQLITE_BUSY));
                }
                reader.rollback().await
            }))?.expect("failed reader upgrade rollback");
            fibers::TEST.try_run(driver, fiber!('_ => async move {
                Db::INSERT_ITEM.run::<Command, _>(&writer, (), (3_i64, ())).await?;
                writer.commit().await
            }))?.expect("reserved writer commit");
            let client = &conn;
            let count = fibers::TEST.try_run(driver, fiber!('_ => async move {
                Db::INSERT_ITEM.run::<Command, _>(client, (), (2_i64, ())).await?;
                assert_eq!(Db::INSERT_RETURNING.run::<Value<i64>, _>(client, (), (5_i64, ())).await?, 5);
                Db::COUNT_ITEMS.run::<Value<i64>, _>(client, (), ()).await
            }))?.expect("writes after read lock release");
            assert_eq!(count, 4);
            Ok(Ok(()))
        })
        .expect("contending queries");
        Ok(Ok(()))
    })
}

fn zero_delay_yields(runtime: Runtime) -> Result<(), plan::Error> {
    let mut limits = LIMITS;
    let mut budget = limits.work.call;
    budget.busy.interval = Duration::ZERO;
    limits.work = Work::uniform(budget);
    let dir = common::Shutdown::try_dir("cartel-sqlite-contention")?;
    let [peer, main] = plan::Plan::try_pair(runtime, dir.path(), limits, Slots::fixed::<1>())?;
    peer.try_run("peer installation", |peerloop, mut peer| {
        main.try_run("contending installation", |driver, mut conn| {
            fibers::TEST
                .try_run(
                    driver,
                    Db::INSERT_ITEM.run::<Command, _>(&conn, (), (0_i64, ())),
                )?
                .expect("seed");
            for id in [1, 3] {
                let blocker = fibers::TEST
                    .try_run(peerloop, hold_write(&mut peer, id))?
                    .expect("hold write");
                let client = &mut conn;
                if id == 1 {
                    let client = &*client;
                    {
                        let cancel = Db::INSERT_ITEM.run::<Command, _>(client, (), (99_i64, ()));
                        let mut cancel = Task::new(cancel);
                        assert!(
                            fibers::TEST
                                .try_run(driver, fibers::TEST.poll_once(Pin::new(&mut cancel)))?
                                .is_none()
                        );
                    }
                    let write = Db::INSERT_ITEM.run::<Command, _>(client, (), (99_i64, ()));
                    let mut pending = pin!(Task::new(write));
                    fibers::TEST.try_run(driver, fiber!('_ => async move {
                        assert!(fibers::TEST.poll_once(pending.as_mut()).await.is_none());
                        assert!(matches!(Db::COUNT_ITEMS.run::<Value<i64>, _>(client, (), ()).await,
                            Err(Error::ReentrantQuery)));
                    }))?;
                }
                let mut query = pin!(Task::new(fiber!('_ => async move {
                    if id == 1 {
                        let mut rows = Db::INSERT_RETURNING.cursor::<i64, _>(client, (2_i64, ()));
                        assert_eq!(rows.next().await?, Some(2));
                        rows.finish().await
                    } else {
                        for id in [4_i64, 5] {
                            Db::INSERT_ITEM.run::<Command, _>(client, (), (id, ())).await?;
                        }
                        assert_eq!(Db::COUNT_ITEMS.run::<Value<i64>, _>(client, (), ()).await?, 6);
                        Ok(())
                    }
                })));
                for _ in 0..2 {
                    assert!(
                        fibers::TEST
                            .try_run(driver, fibers::TEST.poll_once(query.as_mut()))?
                            .is_none()
                    );
                }
                fibers::TEST
                    .try_run(peerloop, blocker.commit())?
                    .expect("release write");
                fibers::TEST
                    .try_run(driver, query.as_mut())?
                    .expect("resumed write");
            }
            let blocker = fibers::TEST
                .try_run(peerloop, hold_write(&mut peer, 6))?
                .expect("hold second write");
            fibers::TEST.try_run(driver, fiber!('_ => async move {
                let input = String::from("99");
                let mut leaked =
                    Task::new(Db::INSERT_ITEM.run::<Command, _>(&conn, (), (input.as_str(), ())));
                assert!(fibers::TEST.poll_once(Pin::new(&mut leaked)).await.is_none());
                mem::forget(leaked);
                drop(input);
                assert!(matches!(Db::COUNT_ITEMS.run::<Value<i64>, _>(&conn, (), ()).await,
                    Err(Error::ReentrantQuery)));
            }))?;
            fibers::TEST
                .try_run(peerloop, blocker.commit())?
                .expect("second write release");
            Ok(Ok(()))
        })
        .expect("contending queries");
        Ok(Ok(()))
    })
}
