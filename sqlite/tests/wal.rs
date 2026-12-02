use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use common::wal::*;
use dope_runtime::process::lifecycle;
use dope_test::fibers;
use dope_test::harness::support::file::Directory;
use std::{env, num::NonZero, path::Path};

pub mod common;

#[test]
fn wal_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary has one test; installation precedes every SQLite call
    // and worker start. Only Cartel uses installed SQLite; Core handles and
    // allocations remain exclusively owned by their originating worker until release.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    checkpoint_pages_fit_native_range(runtime)?;
    reader_sees_wal_commit(runtime)
}

fn checkpoint_pages_fit_native_range(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "cartel-sqlite-checkpoint-pages",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary directory");
    let path = dir.path().join("database.db");
    let maximum = i32::MAX as u32;
    for value in [maximum, maximum + 1] {
        let mut wal = cartel_sqlite::Wal::new();
        wal.checkpoint(cartel_sqlite::Checkpoint::Pages(
            NonZero::new(value).expect("positive checkpoint threshold"),
        ));
        let target = cartel_sqlite::OpenOptions::new()
            .journal(cartel_sqlite::Journal::Wal(wal))
            .open(runtime, &path)
            .map_err(plan::Error::Client)?;
        let result =
            plan::Plan::<common::catalog::Commands>::try_new(target, LIMITS, MEMORY)?.try_install();
        if value == maximum {
            result.expect("maximum native checkpoint threshold");
        } else {
            assert!(matches!(
                result,
                Err(plan::Failure::Install(
                    cartel_sqlite::open::Error::Step(cartel_sqlite::Error::CheckpointPages {
                        value: actual,
                    })
                )) if actual == value
            ));
        }
    }
    Ok(())
}

fn reader_sees_wal_commit(runtime: Runtime) -> Result<(), plan::Error> {
    use lifecycle::Task as _;

    let dir = Directory::try_with(&env::temp_dir(), "cartel-sqlite-wal", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = dir.path().join("database.db");
    let read_db = database(runtime, &path)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let peer_read = database(runtime, &path)?;
    let peer_write = database(runtime, &path)?;
    plan::Plan::<WalDatabase>::try_new(read_db, LIMITS, MEMORY)?
        .try_run(|driver, mut reader| {
            let (mut native, _) = reader.split();
            let mut transaction = fibers::TEST
                .try_run(driver, native.transaction())
                .expect("reader driver")
                .expect("read transaction");
            fibers::TEST
                .try_run(
                    driver,
                    WalDatabase::INSERT_ITEM.execute(&mut transaction, (1_i64, ())),
                )
                .expect("reader driver")
                .expect("uncommitted row");
            let ((), uncommitted) = lifecycle::Entry(move || {
                plan::Plan::<WalDatabase>::try_new(peer_read, LIMITS, MEMORY)
                    .expect("peer read plan")
                    .try_count(WalDatabase::COUNT_ITEMS)
                    .expect("peer read scope")
                    .expect("peer count")
            })
            .with(|| ())
            .expect("peer reader start and join");
            assert_eq!(uncommitted, 1);
            fibers::TEST
                .try_run(driver, transaction.rollback())
                .expect("reader driver")
                .expect("rollback");
            assert_eq!(
                fibers::TEST
                    .try_run(
                        driver,
                        WalDatabase::COUNT_ITEMS.value::<i64, _>(&mut native, ())
                    )
                    .expect("reader driver")
                    .expect("rolled back rows"),
                1
            );

            lifecycle::Entry(move || {
                plan::Plan::<WalDatabase>::try_new(peer_write, LIMITS, MEMORY)
                    .expect("peer write plan")
                    .try_run(|driver, mut writer| {
                        let (mut native, _) = writer.split();
                        fibers::TEST.try_run(
                            driver,
                            WalDatabase::INSERT_ITEM.execute(&mut native, (1_i64, ())),
                        )
                    })
                    .expect("peer write scope")
                    .expect("peer write");
            })
            .with(|| ())
            .expect("peer writer start and join");
            assert_eq!(
                fibers::TEST
                    .try_run(
                        driver,
                        WalDatabase::COUNT_ITEMS.value::<i64, _>(&mut native, ())
                    )
                    .expect("reader driver")
                    .expect("committed rows"),
                2
            );
            Ok(Ok(()))
        })
        .expect("WAL reader scope")
}
