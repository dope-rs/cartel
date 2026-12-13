use crate::common::catalog::*;
use crate::common::{Probe as _, Sealed as _, Shutdown, plan};
use cartel_sqlite::runtime::Runtime;
use cartel_sqlite::{
    Access, Action, Catalog, Error, OpenOptions, Progress, RequestPhase, Value, open,
};
use dope_core::{dope_sys::thread, driver::settings::demands::slots::Slots};
use dope_fiber::fiber;
use dope_runtime::process;
use dope_test::turn;
use std::{num::NonZero, path::Path, time};

#[test]
fn work_limit_releases() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::limits::work_limit_releases").expect("child") {
        return Ok(());
    }
    let dir = Shutdown::try_dir("cartel-sqlite-open-limits")?;
    let stats = dir.path().join("statistics.db");
    let utf16 = dir.path().join("utf16.db");
    let busy = dir.path().join("contention.db");
    let analyze = [
        "ANALYZE",
        "WITH RECURSIVE copies(n) AS (
            VALUES(1) UNION ALL SELECT n + 1 FROM copies WHERE n < 1024
        ) INSERT INTO sqlite_stat1 SELECT 'items', NULL, '1' FROM copies",
    ];
    let runtime = Runtime::setup(&[
        (&stats, &[], &analyze, "statistics fixture"),
        (
            &utf16,
            &["PRAGMA encoding='UTF-16le'"],
            &[],
            "UTF-16 fixture",
        ),
    ])?;
    path_is_admitted(runtime);
    open_work_is_aggregate(runtime, dir.path())?;
    plan::Plan::<Commands>::try_memory(runtime, &SHORT_WORK_COMMANDS[..2], LIMITS, MEMORY)?
        .try_install()?
        .expect("short command prefix fits the open work budget");
    let mut limits = LIMITS;
    limits.work.open.progress = Progress::new(NonZero::<u64>::MIN);
    for error in [
        plan::Plan::<Commands>::try_memory(runtime, SHORT_WORK_COMMANDS, LIMITS, MEMORY)?
            .try_rejected()?,
        plan::Plan::<Stable>::try_file(runtime, &stats, &[], limits, MEMORY)?.try_rejected()?,
    ] {
        assert!(matches!(error, Error::WorkExhausted), "{error:?}");
    }
    startup_timeout_releases(runtime, &busy)?;
    for (path, access) in [
        (&busy, Access::Read),
        (&stats, Access::Create),
        (&utf16, Access::Create),
    ] {
        let db = OpenOptions::new().access(access).open(runtime, path)?;
        let count = plan::Plan::try_new(db, LIMITS, MEMORY)?.try_count("reopen", Stable::COUNT)?;
        assert_eq!(count, 1, "{path:?}");
    }
    Ok(())
}

fn path_is_admitted(runtime: Runtime) {
    let mut exact = OpenOptions::new();
    exact.path_bytes(3);
    assert!(exact.open(runtime, "abc").is_ok());
    assert!(matches!(
        exact.open(runtime, "abcd"),
        Err(Error::PathBytes {
            actual: 4,
            capacity: 3
        })
    ));
    for (path, position) in [("\0bc", 0), ("a\0c", 1), ("ab\0", 2), ("a\0\0", 1)] {
        assert!(matches!(
            exact.open(runtime, path),
            Err(Error::PathNul(at)) if at == position
        ));
    }
}

fn open_work_is_aggregate(runtime: Runtime, dir: &Path) -> Result<(), plan::Error> {
    let mut bounded = LIMITS;
    bounded.work.open.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(69));
    for (name, commands, limits, rows) in [
        ("bounded.db", EXPENSIVE_COMMANDS, LIMITS, Some(0)),
        ("single.db", SINGLE_WORK_COMMANDS, bounded, None),
        ("aggregate.db", AGGREGATE_WORK_COMMANDS, bounded, Some(1001)),
    ] {
        let path = dir.join(name);
        let install = plan::Plan::<Commands>::try_file(runtime, &path, commands, limits, MEMORY)?;
        if let Some(rows) = rows {
            assert!(matches!(install.try_rejected()?,
                Error::WorkLimit { action: Action::Step, code }
                    if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
            ));
            assert_eq!(
                plan::Plan::try_file(runtime, &path, &[], LIMITS, MEMORY)?
                    .try_count("SQLite count scope", Aggregate::COUNT)?,
                rows
            );
        } else {
            install
                .try_install()?
                .expect("one command fits the open work budget");
        }
    }
    Ok(())
}

fn busy_polls<I: Catalog>(runtime: Runtime, path: &Path, retries: NonZero<u32>) -> usize {
    let mut limits = LIMITS;
    limits.work.open.busy.window = time::Duration::MAX;
    limits.work.open.busy.interval = time::Duration::ZERO;
    limits.work.open.busy.retries = retries;
    plan::Plan::<I>::try_file(runtime, path, CONTENDED_COMMANDS, limits, MEMORY)
        .expect("yielding contention plan")
        .stored(|stage, core| {
            let mut cleanup = open::Completion::new();
            let mut polls = 0;
            assert!(matches!(
                core.drive(plan::Polls {
                    root: stage.pinned().install(&mut cleanup),
                    count: &mut polls,
                }),
                Ok(Err(open::Error::Step(Error::Busy { action: Action::Step, code })))
                    if code.primary() == libsqlite3_sys::SQLITE_BUSY
            ));
            assert!(cleanup.take().is_ok(), "yielded startup cleanup");
            polls
        })
        .expect("yielding SQLite scope")
}

fn startup_timeout_releases(runtime: Runtime, path: &Path) -> Result<(), plan::Error> {
    let holder = plan::Plan::<Stable>::try_file(runtime, path, STABLE_COMMANDS, LIMITS, MEMORY)?;
    let rival = OpenOptions::new()
        .open(runtime, path)?
        .commands(CONTENDED_COMMANDS)?;
    holder
        .try_run("command contention scope", |driver, mut conn| {
            turn::TEST.try_run(driver, fiber!('_ => async move {
                let tx = conn.transaction().await?;
                let count = Stable::COUNT.run::<Value<i64>, _>(&tx, (), ()).await?;
                assert_eq!(count, 1);
                let once = NonZero::<u32>::MIN;
                assert_eq!(busy_polls::<VaultTwo>(runtime, path, once), 2);
                Stable::insert(&tx, 2).await?;
                thread::Join::scope(
                    move || {
                        for (retries, expected) in [
                            (once, 2..=2),
                            (once.saturating_add(4_095), 2..=100),
                        ] {
                            let polls = busy_polls::<Commands>(runtime, path, retries);
                            assert!(expected.contains(&polls), "startup polls: {polls}");
                        }
                        let mut limits = LIMITS;
                        limits.work.open.busy.window = time::Duration::from_millis(20);
                        let result = plan::Plan::<Commands>::try_with(rival, limits, MEMORY, Slots::ZERO)
                            .expect("contention plan construction failed")
                            .try_rejected().expect("contention driver");
                        assert!(
                            matches!(result, Error::RequestTimeout { elapsed, action: Action::Step, code }
                                if elapsed.phase() == RequestPhase::Contention && code.primary() == 5),
                            "contention must exhaust the startup deadline"
                        );
                    },
                    process::STACK,
                    |join| join.finish(),
                )
                .expect("contention worker failed");
                tx.rollback().await?;
                Ok::<(), Error>(())
            }))
        })?;

    plan::Plan::<Commands>::try_file(runtime, path, CONTENDED_COMMANDS, LIMITS, MEMORY)?
        .try_install()?
        .expect("SQLite installation succeeds");
    Ok(())
}
