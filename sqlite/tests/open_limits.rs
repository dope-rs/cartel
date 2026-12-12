use crate::common::{Shutdown, plan};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Access, Action, Error, OpenOptions, Progress, RequestPhase, Value, open};
use common::catalog::*;
use dope_core::{driver::settings::demands::slots::Slots, platform::thread};
use dope_fiber::{dope, fiber};
use dope_runtime::process;
use dope_test::fibers;
use std::{num::NonZero, path::Path, time};

pub mod common;

#[test]
fn work_limit_releases() -> Result<(), plan::Error> {
    // SAFETY: no SQLite call can pass this binary's initializer before it returns.
    // Only Cartel uses installed SQLite; native handles remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    let dir = Shutdown::try_dir("cartel-sqlite-open-limits")?;
    path_is_admitted(runtime);
    open_work_is_aggregate(runtime, dir.path())?;
    short_commands_limit(runtime)?;
    startup_timeout_releases(runtime, &dir.path().join("contention.db"))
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
        let result = plan::Plan::<Commands>::try_file(runtime, &path, commands, limits, MEMORY)?
            .try_install()?;
        if let Some(rows) = rows {
            assert!(matches!(result,
                Err(open::RunError::Install(open::Error::Step(Error::WorkLimit {
                    action: Action::Step, code
                }))) if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
            ));
            assert_eq!(
                plan::Plan::try_file(runtime, &path, &[], LIMITS, MEMORY)?
                    .try_count("SQLite count scope", Aggregate::COUNT)?,
                rows
            );
        } else {
            result.expect("one command fits the open work budget");
        }
    }
    Ok(())
}

fn short_commands_limit(runtime: Runtime) -> Result<(), plan::Error> {
    for (commands, fits) in [
        (&SHORT_WORK_COMMANDS[..2], true),
        (SHORT_WORK_COMMANDS, false),
    ] {
        let result =
            plan::Plan::<Commands>::try_memory(runtime, commands, LIMITS, MEMORY)?.try_install()?;
        if fits {
            result.expect("short command prefix fits the open work budget");
        } else {
            assert!(matches!(
                result,
                Err(open::RunError::Install(open::Error::Step(
                    Error::WorkExhausted
                )))
            ));
        }
    }
    Ok(())
}

fn startup_timeout_releases(runtime: Runtime, path: &Path) -> Result<(), plan::Error> {
    let holder = plan::Plan::<Stable>::try_file(runtime, path, STABLE_COMMANDS, LIMITS, MEMORY)?;
    let rival = OpenOptions::new()
        .open(runtime, path)?
        .commands(CONTENDED_COMMANDS)?;
    holder
        .try_run("command contention scope", |driver, mut conn| {
            fibers::TEST.try_run(driver, fiber!('_ => async move {
                let count = Stable::COUNT.run::<Value<i64>, _>(&conn, (), ()).await?;
                assert_eq!(count, 1);
                let tx = conn.transaction().await?;
                Stable::insert(&tx, 2).await?;
            thread::Join::scope(
                move || {
                    for (retries, expected) in [
                        (NonZero::<u32>::MIN, 2..=2),
                        (NonZero::<u32>::MIN.saturating_add(4_095), 2..=100),
                    ] {
                        let mut limits = LIMITS;
                        limits.work.open.busy.window = time::Duration::MAX;
                        limits.work.open.busy.interval = time::Duration::ZERO;
                        limits.work.open.busy.retries = retries;
                        plan::Plan::<Commands>::try_file(
                            runtime, path, CONTENDED_COMMANDS, limits, MEMORY,
                        ).expect("yielding contention plan")
                            .stored(|stage, core| {
                                let mut cleanup = open::Completion::new();
                                let mut polls = 0;
                                assert!(matches!(
                                    core.drive(plan::Polls {
                                        root: stage.pinned().install(&mut cleanup),
                                        count: &mut polls,
                                    }),
                                    Ok(Err(open::Error::Step(Error::Busy {
                                        action: Action::Step, code,
                                    }))) if code.primary() == libsqlite3_sys::SQLITE_BUSY
                                ));
                                assert!(expected.contains(&polls), "startup polls: {polls}");
                                assert!(cleanup.take().is_ok(), "yielded startup cleanup");
                            })
                            .expect("yielding SQLite scope");
                    }
                    let mut limits = LIMITS;
                    limits.work.open.busy.window = time::Duration::from_millis(20);
                    let result = plan::Plan::<Commands>::try_with(rival, limits, MEMORY, Slots::ZERO)
                        .expect("contention plan construction failed")
                        .try_install().expect("contention driver");
                    assert!(
                        matches!(result, Err(open::RunError::Install(
                        open::Error::Step(Error::RequestTimeout {
                            elapsed,
                            action: Action::Step,
                            code,
                        })
                    )) if elapsed.phase() == RequestPhase::Contention && code.primary() == 5),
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
    assert_eq!(
        plan::Plan::try_new(
            OpenOptions::new()
                .access(Access::Read)
                .open(runtime, path)?,
            LIMITS,
            MEMORY,
        )?
        .try_count("SQLite count scope", Stable::COUNT)?,
        1
    );
    Ok(())
}
