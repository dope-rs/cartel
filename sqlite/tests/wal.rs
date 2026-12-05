use crate::common::{catalog::Commands, plan};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Command, Value};
use common::{MEMORY, engine::contend::LIMITS, wal::*};
use dope_core::platform::thread;
use dope_runtime::process;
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
    checkpoint_range(runtime)?;
    reader_sees_wal_commit(runtime)
}

fn checkpoint_range(runtime: Runtime) -> Result<(), plan::Error> {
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
        let result = plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"));
        if value == maximum {
            result.expect("maximum native checkpoint threshold");
        } else {
            assert!(matches!(
                result,
                Err(plan::Cause::Start(plan::Failure::Install(
                    cartel_sqlite::open::Error::Step(cartel_sqlite::Error::CheckpointPages {
                        value: actual,
                    })
                ))) if actual == value
            ));
        }
    }
    Ok(())
}

fn reader_sees_wal_commit(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = Directory::try_with(&env::temp_dir(), "cartel-sqlite-wal", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = dir.path().join("database.db");
    let mut wal = cartel_sqlite::Wal::new();
    wal.checkpoint(cartel_sqlite::Checkpoint::Manual)
        .retain(Some(1 << 20));
    let mut options = cartel_sqlite::OpenOptions::new();
    options
        .journal(cartel_sqlite::Journal::Wal(wal))
        .synchronous(cartel_sqlite::Synchronous::Normal)
        .mapped_bytes(1 << 20);
    let read_db = options
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(COMMANDS)
        .map_err(plan::Error::Client)?;
    let readpeer = options.open(runtime, &path).map_err(plan::Error::Client)?;
    let write_db = options.open(runtime, &path).map_err(plan::Error::Client)?;
    plan::Plan::<Db>::try_new(read_db, LIMITS, MEMORY)?
        .try_run(
            |driver, mut reader| {
                let (mut native, _) = reader.split();
                let mut tx = fibers::TEST
                    .try_run(driver, native.transaction())
                    .expect("reader driver")
                    .expect("read transaction");
                fibers::TEST
                    .try_run(
                        driver,
                        Db::INSERT_ITEM.run::<Command, _>(&mut tx, (), (1_i64, ())),
                    )
                    .expect("reader driver")
                    .expect("uncommitted row");
                let pending = thread::Join::scope(
                    move || {
                        plan::Plan::<Db>::try_new(readpeer, LIMITS, MEMORY)
                            .expect("peer read plan")
                            .try_count(Db::COUNT_ITEMS, |native| native.expect("native runtime"))
                            .expect("peer read scope")
                            .expect("peer count")
                    },
                    process::STACK,
                    |join| join.finish(),
                )
                .expect("peer reader start and join");
                assert_eq!(pending, 1);
                fibers::TEST
                    .try_run(driver, tx.rollback())
                    .expect("reader driver")
                    .expect("rollback");
                assert_eq!(
                    fibers::TEST
                        .try_run(
                            driver,
                            Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut native, (), ())
                        )
                        .expect("reader driver")
                        .expect("rolled back rows"),
                    1
                );

                thread::Join::scope(
                    move || {
                        plan::Plan::<Db>::try_new(write_db, LIMITS, MEMORY)
                            .expect("peer write plan")
                            .try_run(
                                |driver, mut writer| {
                                    let (mut native, _) = writer.split();
                                    fibers::TEST.try_run(
                                        driver,
                                        Db::INSERT_ITEM.run::<Command, _>(
                                            &mut native,
                                            (),
                                            (1_i64, ()),
                                        ),
                                    )
                                },
                                |native| native.expect("native runtime"),
                            )
                            .expect("peer write scope")
                            .expect("peer write");
                    },
                    process::STACK,
                    |join| join.finish(),
                )
                .expect("peer writer start and join");
                assert_eq!(
                    fibers::TEST
                        .try_run(
                            driver,
                            Db::COUNT_ITEMS.run::<Value<i64>, _>(&mut native, (), ())
                        )
                        .expect("reader driver")
                        .expect("committed rows"),
                    2
                );
                Ok(Ok(()))
            },
            |native| native.expect("native runtime"),
        )
        .expect("WAL reader scope")
}
