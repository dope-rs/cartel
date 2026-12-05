use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Command, Error, OpenOptions, Value, Work};
use common::{MEMORY, engine::contend::*};
use dope_core::{driver::settings::demands::slots::Slots, executor::task::Task};
use dope_test::{fibers, harness::support::file::Directory};
use std::{
    env, mem,
    pin::{Pin, pin},
    time::Duration,
};

pub mod common;

#[test]
fn contention() -> Result<(), plan::Error> {
    // SAFETY: this test installs SQLite once; both native owners remain on this worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    timer_matches_delay(runtime)?;
    busy_failure_is_causal(runtime)?;
    zero_delay_yields(runtime)
}

fn timer_matches_delay(runtime: Runtime) -> Result<(), plan::Error> {
    let (mut limits, memory) = (LIMITS, MEMORY);
    let mut budget = limits.work.call;
    budget.busy.interval = Duration::ZERO;
    limits.work = Work::uniform(budget);
    let db = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    let ready = plan::Plan::<Db>::try_with(db, limits, memory, Slots::ZERO)?;
    assert!(ready.layout().schedule().timers() == Slots::ZERO);

    let (mut limits, memory) = (LIMITS, MEMORY);
    limits.work.open.busy.interval = Duration::ZERO;
    let db = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    let ready = plan::Plan::<Db>::try_with(db, limits, memory, Slots::ZERO)?;
    assert!(ready.layout().schedule().timers() == Slots::fixed::<1>());
    Ok(())
}

fn busy_failure_is_causal(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-contention-cause",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("database.db");
    let db = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let peer = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let main = plan::Plan::<Db>::try_with(db, LIMITS, MEMORY, Slots::fixed::<2>())?;
    plan::Plan::<Db>::try_with(peer, LIMITS, MEMORY, Slots::fixed::<2>())?
        .try_run(
            |peerloop, mut peer| {
                let (mut peerdb, _) = peer.split();
                main.try_run(|driver, mut conn| {
                let (mut native, _) = conn.split();
                fibers::TEST
                    .try_run(peerloop, Db::INSERT_ITEM.run::<Command, _>(&mut peerdb, (), (1_i64, ())))
                    .expect("peer driver")
                    .expect("seed peer");
                let mut blocker = fibers::TEST
                    .try_run(peerloop, peerdb.transaction())
                    .expect("peer driver")
                    .expect("read transaction");
                assert_eq!(
                    fibers::TEST
                        .try_run(peerloop, Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut blocker, (), ()))
                        .expect("peer driver")
                        .expect("read lock"),
                    1
                );
                let result = fibers::TEST
                    .try_run(
                        driver,
                        Db::INSERT_RETURNING.run::<Value<i64>, _>(&mut native, (), (2_i64, ())),
                    )
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::Busy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                fibers::TEST
                    .try_run(peerloop, blocker.commit())
                    .expect("peer driver")
                    .expect("read release");
                fibers::TEST
                    .try_run(driver, Db::INSERT_ITEM.run::<Command, _>(&mut native, (), (2_i64, ())))
                    .expect("query driver")
                    .expect("retry write");

                assert_eq!(
                    fibers::TEST
                        .try_run(
                            driver,
                            Db::INSERT_RETURNING.run::<Value<i64>, _>(&mut native, (), (5_i64, ()))
                        )
                        .expect("query driver")
                        .expect("returned row"),
                    5
                );
                let mut blocker = fibers::TEST
                    .try_run(peerloop, peerdb.transaction())
                    .expect("peer driver")
                    .expect("write transaction");
                fibers::TEST
                    .try_run(peerloop, Db::INSERT_ITEM.run::<Command, _>(&mut blocker, (), (3_i64, ())))
                    .expect("peer driver")
                    .expect("peer write after reset");

                let mut tx = fibers::TEST
                    .try_run(driver, native.transaction())
                    .expect("query driver")
                    .expect("transaction");
                let result = fibers::TEST
                    .try_run(driver, Db::INSERT_ITEM.run::<Command, _>(&mut tx, (), (4_i64, ())))
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::TransactionBusy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                let result = fibers::TEST
                    .try_run(driver, Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut tx, (), ()))
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::TransactionBusy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                fibers::TEST
                    .try_run(driver, tx.rollback())
                    .expect("query driver")
                    .expect("failed transaction rollback");
                fibers::TEST
                    .try_run(peerloop, blocker.commit())
                    .expect("peer driver")
                    .expect("write release");
                assert_eq!(
                    fibers::TEST
                        .try_run(driver, Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut native, (), ()))
                        .expect("query driver")
                        .expect("final rows"),
                    4
                );
                Ok(Ok(()))
            },
                |native| native.expect("native runtime"),
            )
            .expect("contending installation")
            .expect("contending queries");
                Ok(Ok(()))
            },
            |native| native.expect("native runtime"),
        )
        .expect("peer installation")
}

fn zero_delay_yields(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-contention-yield",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("database.db");
    let db = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let peer = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let (mut limits, memory) = (LIMITS, MEMORY);
    let mut budget = limits.work.call;
    budget.busy.interval = Duration::ZERO;
    limits.work = Work::uniform(budget);
    let main = plan::Plan::<Db>::try_with(db, limits, memory, Slots::fixed::<1>())?;
    plan::Plan::<Db>::try_with(peer, limits, memory, Slots::fixed::<1>())?
        .try_run(
            |peerloop, mut peer| {
                let (mut peerdb, _) = peer.split();
                main.try_run(
                    |driver, mut conn| {
                        let (mut native, _) = conn.split();
                        fibers::TEST
                            .try_run(
                                driver,
                                Db::INSERT_ITEM.run::<Command, _>(&mut native, (), (0_i64, ())),
                            )
                            .expect("query driver")
                            .expect("seed");
                        let mut blocker = fibers::TEST
                            .try_run(peerloop, peerdb.transaction())
                            .expect("peer driver")
                            .expect("peer transaction");
                        fibers::TEST
                            .try_run(
                                peerloop,
                                Db::INSERT_ITEM.run::<Command, _>(&mut blocker, (), (1_i64, ())),
                            )
                            .expect("peer driver")
                            .expect("hold write");
                        {
                            let mut cancel = pin!(Task::new(Db::INSERT_ITEM.run::<Command, _>(
                                &mut native,
                                (),
                                (99_i64, ())
                            )));
                            assert!(
                                fibers::TEST
                                    .try_run(driver, fibers::TEST.poll_once(cancel.as_mut()))
                                    .expect("query driver")
                                    .is_none()
                            );
                        }
                        {
                            let mut query = pin!(Task::new(Db::INSERT_ITEM.run::<Command, _>(
                                &mut native,
                                (),
                                (2_i64, ())
                            )));
                            assert!(
                                fibers::TEST
                                    .try_run(driver, fibers::TEST.poll_once(query.as_mut()))
                                    .expect("query driver")
                                    .is_none()
                            );
                            fibers::TEST
                                .try_run(peerloop, blocker.commit())
                                .expect("peer driver")
                                .expect("release write");
                            fibers::TEST
                                .try_run(driver, query.as_mut())
                                .expect("query driver")
                                .expect("resumed write");
                        }
                        assert_eq!(
                            fibers::TEST
                                .try_run(
                                    driver,
                                    Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut native, (), ())
                                )
                                .expect("query driver")
                                .expect("final rows"),
                            3
                        );
                        let mut blocker = fibers::TEST
                            .try_run(peerloop, peerdb.transaction())
                            .expect("peer driver")
                            .expect("second write transaction");
                        fibers::TEST
                            .try_run(
                                peerloop,
                                Db::INSERT_ITEM.run::<Command, _>(&mut blocker, (), (4_i64, ())),
                            )
                            .expect("peer driver")
                            .expect("hold second write");
                        let input = String::from("99");
                        let mut leaked = Task::new(Db::INSERT_ITEM.run::<Command, _>(
                            &mut native,
                            (),
                            (input.as_str(), ()),
                        ));
                        assert!(
                            fibers::TEST
                                .try_run(driver, fibers::TEST.poll_once(Pin::new(&mut leaked),))
                                .expect("query driver")
                                .is_none()
                        );
                        mem::forget(leaked);
                        drop(input);
                        assert!(matches!(
                            fibers::TEST
                                .try_run(
                                    driver,
                                    Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut native, (), ())
                                )
                                .expect("query driver"),
                            Err(Error::ReentrantQuery)
                        ));
                        fibers::TEST
                            .try_run(peerloop, blocker.commit())
                            .expect("peer driver")
                            .expect("second write release");
                        Ok(Ok(()))
                    },
                    |native| native.expect("native runtime"),
                )
                .expect("contending installation")
                .expect("contending queries");
                Ok(Ok(()))
            },
            |native| native.expect("native runtime"),
        )
        .expect("peer installation")
}
