use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, Work};
use common::engine::contend::*;
use dope_core::{driver::settings::demands::slots::Slots, executor::task::Task};
use dope_test::{fibers, harness::support::file::Directory};
use std::{env, pin::pin, time::Duration};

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
    let ready = plan::Plan::<ContentionDatabase>::try_with(db, limits, memory, Slots::ZERO)?;
    assert!(ready.layout().schedule().timers() == Slots::ZERO);

    let (mut limits, memory) = (LIMITS, MEMORY);
    limits.work.open.busy.interval = Duration::ZERO;
    let db = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    let ready = plan::Plan::<ContentionDatabase>::try_with(db, limits, memory, Slots::ZERO)?;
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
    let main = plan::Plan::<ContentionDatabase>::try_with(db, LIMITS, MEMORY, Slots::fixed::<2>())?;
    plan::Plan::<ContentionDatabase>::try_with(peer, LIMITS, MEMORY, Slots::fixed::<2>())?
        .try_run(|peer_driver, mut peer| {
            let (mut peer_native, _) = peer.split();
            main.try_run(|driver, mut connection| {
                let (mut native, _) = connection.split();
                fibers::TEST
                    .try_run(
                        peer_driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut peer_native, (1_i64, ())),
                    )
                    .expect("peer driver")
                    .expect("seed peer");
                let mut blocker = fibers::TEST
                    .try_run(peer_driver, peer_native.transaction())
                    .expect("peer driver")
                    .expect("read transaction");
                assert_eq!(
                    fibers::TEST
                        .try_run(
                            peer_driver,
                            ContentionDatabase::COUNT_ITEMS.value::<i64, _>(&mut blocker, ())
                        )
                        .expect("peer driver")
                        .expect("read lock"),
                    1
                );
                let result = fibers::TEST
                    .try_run(
                        driver,
                        ContentionDatabase::INSERT_RETURNING
                            .value::<i64, _>(&mut native, (2_i64, ())),
                    )
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::Busy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                fibers::TEST
                    .try_run(peer_driver, blocker.commit())
                    .expect("peer driver")
                    .expect("read release");
                fibers::TEST
                    .try_run(
                        driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut native, (2_i64, ())),
                    )
                    .expect("query driver")
                    .expect("retry write");

                assert_eq!(
                    fibers::TEST
                        .try_run(
                            driver,
                            ContentionDatabase::INSERT_RETURNING
                                .value::<i64, _>(&mut native, (5_i64, ()))
                        )
                        .expect("query driver")
                        .expect("returned row"),
                    5
                );
                let mut blocker = fibers::TEST
                    .try_run(peer_driver, peer_native.transaction())
                    .expect("peer driver")
                    .expect("write transaction");
                fibers::TEST
                    .try_run(
                        peer_driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut blocker, (3_i64, ())),
                    )
                    .expect("peer driver")
                    .expect("peer write after reset");

                let mut transaction = fibers::TEST
                    .try_run(driver, native.transaction())
                    .expect("query driver")
                    .expect("transaction");
                let result = fibers::TEST
                    .try_run(
                        driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut transaction, (4_i64, ())),
                    )
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::TransactionBusy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                let result = fibers::TEST
                    .try_run(
                        driver,
                        ContentionDatabase::COUNT_ITEMS.value::<i64, _>(&mut transaction, ()),
                    )
                    .expect("query driver");
                assert!(
                    matches!(result, Err(Error::TransactionBusy { action: Action::Step, code })
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY)
                );
                fibers::TEST
                    .try_run(driver, transaction.rollback())
                    .expect("query driver")
                    .expect("failed transaction rollback");
                fibers::TEST
                    .try_run(peer_driver, blocker.commit())
                    .expect("peer driver")
                    .expect("write release");
                assert_eq!(
                    fibers::TEST
                        .try_run(
                            driver,
                            ContentionDatabase::COUNT_ITEMS.value::<i64, _>(&mut native, ())
                        )
                        .expect("query driver")
                        .expect("final rows"),
                    4
                );
                Ok(Ok(()))
            })
            .expect("contending installation")
            .expect("contending queries");
            Ok(Ok(()))
        })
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
    let main = plan::Plan::<ContentionDatabase>::try_with(db, limits, memory, Slots::fixed::<1>())?;
    plan::Plan::<ContentionDatabase>::try_with(peer, limits, memory, Slots::fixed::<1>())?
        .try_run(|peer_driver, mut peer| {
            let (mut peer_native, _) = peer.split();
            main.try_run(|driver, mut connection| {
                let (mut native, _) = connection.split();
                fibers::TEST
                    .try_run(
                        driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut native, (0_i64, ())),
                    )
                    .expect("query driver")
                    .expect("seed");
                let mut blocker = fibers::TEST
                    .try_run(peer_driver, peer_native.transaction())
                    .expect("peer driver")
                    .expect("peer transaction");
                fibers::TEST
                    .try_run(
                        peer_driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut blocker, (1_i64, ())),
                    )
                    .expect("peer driver")
                    .expect("hold write");
                {
                    let mut cancelled = pin!(Task::new(
                        ContentionDatabase::INSERT_ITEM.execute(&mut native, (99_i64, ()))
                    ));
                    assert!(
                        fibers::TEST
                            .try_run(driver, fibers::TEST.poll_once(cancelled.as_mut()))
                            .expect("query driver")
                            .is_none()
                    );
                }
                {
                    let mut query = pin!(Task::new(
                        ContentionDatabase::INSERT_ITEM.execute(&mut native, (2_i64, ()))
                    ));
                    assert!(
                        fibers::TEST
                            .try_run(driver, fibers::TEST.poll_once(query.as_mut()))
                            .expect("query driver")
                            .is_none()
                    );
                    fibers::TEST
                        .try_run(peer_driver, blocker.commit())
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
                            ContentionDatabase::COUNT_ITEMS.value::<i64, _>(&mut native, ())
                        )
                        .expect("query driver")
                        .expect("final rows"),
                    3
                );
                let mut blocker = fibers::TEST
                    .try_run(peer_driver, peer_native.transaction())
                    .expect("peer driver")
                    .expect("second write transaction");
                fibers::TEST
                    .try_run(
                        peer_driver,
                        ContentionDatabase::INSERT_ITEM.execute(&mut blocker, (4_i64, ())),
                    )
                    .expect("peer driver")
                    .expect("hold second write");
                let input = String::from("99");
                let mut forgotten = Task::new(
                    ContentionDatabase::INSERT_ITEM.execute(&mut native, (input.as_str(), ())),
                );
                assert!(
                    fibers::TEST
                        .try_run(
                            driver,
                            fibers::TEST.poll_once(std::pin::Pin::new(&mut forgotten),)
                        )
                        .expect("query driver")
                        .is_none()
                );
                std::mem::forget(forgotten);
                drop(input);
                assert!(matches!(
                    fibers::TEST
                        .try_run(
                            driver,
                            ContentionDatabase::COUNT_ITEMS.value::<i64, _>(&mut native, ())
                        )
                        .expect("query driver"),
                    Err(Error::ReentrantQuery)
                ));
                fibers::TEST
                    .try_run(peer_driver, blocker.commit())
                    .expect("peer driver")
                    .expect("second write release");
                Ok(Ok(()))
            })
            .expect("contending installation")
            .expect("contending queries");
            Ok(Ok(()))
        })
        .expect("peer installation")
}
