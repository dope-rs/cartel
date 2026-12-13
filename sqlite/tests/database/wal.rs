use crate::common::{
    self, MEMORY, Probe as _, Sealed as _,
    catalog::{Commands, Stable},
    engine::contend::{LIMITS, WAL_COMMANDS},
    plan,
};
use cartel_sqlite::runtime::Runtime;
use cartel_sqlite::{Checkpoint, Error, Journal, OpenOptions, Value, Wal, open};
use dope_core::dope_sys::thread;
use dope_fiber::fiber;
use dope_runtime::process;
use dope_test::turn;
use std::num::NonZero;

#[test]
fn wal_contracts() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::wal::wal_contracts").expect("child") {
        return Ok(());
    }
    let runtime = Runtime::setup(&[])?;
    checkpoint_range(runtime)?;
    reader_sees_wal_commit(runtime)
}

fn checkpoint_range(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-sqlite-checkpoint-pages")?;
    let path = dir.path().join("database.db");
    let maximum = i32::MAX as u32;
    let clamp = i64::MAX as u64;
    for (pages, bytes) in [
        (0, u64::MAX),
        (maximum, 0),
        (maximum, clamp),
        (maximum + 1, clamp),
        (maximum + 1, u64::MAX),
    ] {
        let mut options = OpenOptions::new();
        options.mapped_bytes(bytes);
        let target = if let Some(pages) = NonZero::new(pages) {
            let mut wal = Wal::new();
            wal.checkpoint(Checkpoint::Pages(pages));
            options.journal(Journal::Wal(wal)).open(runtime, &path)?
        } else {
            options.open_memory(runtime)?
        };
        match plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?.try_install()? {
            Ok(()) => assert!(pages == 0 || bytes == 0),
            Err(open::RunError::Install(open::Error::Step(error))) if pages != 0 => match error {
                Error::Mapped { expected, actual } => {
                    assert_eq!((pages, bytes, expected), (maximum, clamp, i64::MAX));
                    assert!((0..expected).contains(&actual));
                }
                Error::CheckpointPages { value } => {
                    assert_eq!((pages, bytes, value), (maximum + 1, clamp, maximum + 1));
                }
                Error::MappedBytes { value } => assert_eq!((bytes, value), (u64::MAX, u64::MAX)),
                error => panic!("{error:?}"),
            },
            error => panic!("{error:?}"),
        }
    }
    Ok(())
}

fn reader_sees_wal_commit(runtime: Runtime) -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-sqlite-wal")?;
    let path = dir.path().join("database.db");
    let mut wal = cartel_sqlite::Wal::new();
    wal.checkpoint(cartel_sqlite::Checkpoint::Manual)
        .retain(Some(1 << 20));
    let mut options = cartel_sqlite::OpenOptions::new();
    options
        .journal(cartel_sqlite::Journal::Wal(wal))
        .synchronous(cartel_sqlite::Synchronous::Normal)
        .mapped_bytes(1 << 20);
    let read_db = options.open(runtime, &path)?.commands(WAL_COMMANDS)?;
    let readpeer = options.open(runtime, &path)?;
    let write_db = options.open(runtime, &path)?;
    plan::Plan::<Stable>::try_new(read_db, LIMITS, MEMORY)?.try_run(
        "WAL reader scope",
        |driver, mut reader| {
            turn::TEST.try_run(
                driver,
                fiber!('_ => async move {
                    let tx = reader.transaction().await?;
                    Stable::insert(&tx, 1).await?;
                    let pending = thread::Join::scope(
                        move || {
                            plan::Plan::<Stable>::try_new(readpeer, LIMITS, MEMORY)
                                .expect("peer read plan")
                                .try_count("peer read scope", Stable::COUNT)
                                .expect("peer count")
                        },
                        process::STACK,
                        |join| join.finish(),
                    )
                    .expect("peer reader start and join");
                    assert_eq!(pending, 1);
                    tx.rollback().await?;
                    assert_eq!(Stable::COUNT.run::<Value<i64>, _>(&reader, (), ()).await?, 1);

                    thread::Join::scope(
                        move || {
                            plan::Plan::<Stable>::try_new(write_db, LIMITS, MEMORY)
                                .expect("peer write plan")
                                .try_run("peer write scope", |driver, writer| {
                                    turn::TEST.try_run(driver, Stable::insert(&writer, 1))
                                })
                                .expect("peer write");
                        },
                        process::STACK,
                        |join| join.finish(),
                    )
                    .expect("peer writer start and join");
                    assert_eq!(Stable::COUNT.run::<Value<i64>, _>(&reader, (), ()).await?, 2);
                    Ok(())
                }),
            )
        },
    )
}
