use crate::common::{Shutdown, plan};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Access, Action, Command, Error, OpenOptions, Progress, RequestPhase, open};
use common::catalog::*;
use dope_core::executor::Build as _;
use dope_core::{
    driver::{
        life::creation,
        settings::{self, claim, demands::slots::Slots},
    },
    platform::thread,
};
use dope_manifold::timing::Throughput;
use dope_runtime::process;
use dope_test::fibers;
use dope_test::harness::support::file::Directory;
use std::num::NonZero;
use std::path::Path;
use std::time;

pub mod common;

#[test]
fn work_limit_releases() -> Result<(), plan::Error> {
    // SAFETY: no SQLite call can pass this binary's initializer before it returns.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    {
        let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let dir = Directory::try_with(base, "cartel-sqlite-bounded-command", |removed| {
            removed.expect("temporary directory cleanup")
        })
        .expect("temporary path");
        let path = dir.path().join("catalog.db");
        let target = OpenOptions::new()
            .open(runtime, &path)
            .map_err(plan::Error::Client)?
            .commands(EXPENSIVE_COMMANDS)
            .map_err(plan::Error::Client)?;
        let result = plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"));
        assert!(matches!(result,
            Err(plan::Cause::Start(plan::Failure::Install(
                open::Error::Step(Error::WorkLimit {
                    action: Action::Step, code
                })
            ))) if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
        ));
        assert_eq!(
            plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
                .try_count(Bounded::COUNT, |native| native.expect("native runtime"))
                .expect("SQLite count scope")?,
            0
        );
    }
    open_work_is_aggregate(runtime)?;
    short_commands_limit(runtime)?;
    use_connection_limits(runtime)?;
    startup_timeout_releases(runtime)?;
    readonly_reuses_schema(runtime)
}

fn open_work_is_aggregate(runtime: Runtime) -> Result<(), plan::Error> {
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let mut bounded = LIMITS;
    bounded.work.open.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(69));

    let one = Directory::try_with(base, "cartel-sqlite-single-open-work", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let target = OpenOptions::new()
        .open(runtime, &one.path().join("catalog.db"))
        .map_err(plan::Error::Client)?
        .commands(SINGLE_WORK_COMMANDS)
        .map_err(plan::Error::Client)?;
    plan::Plan::<Commands>::try_new(target, bounded, MEMORY)?
        .try_install(|native| native.expect("native runtime"))
        .expect("one command fits the open work budget");

    let sum = Directory::try_with(base, "cartel-sqlite-aggregate-open-work", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = sum.path().join("catalog.db");
    let target = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(AGGREGATE_WORK_COMMANDS)
        .map_err(plan::Error::Client)?;
    let result = plan::Plan::<Commands>::try_new(target, bounded, MEMORY)?
        .try_install(|native| native.expect("native runtime"));
    assert!(matches!(result,
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::WorkLimit {
                action: Action::Step, code
            })
        ))) if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT
    ));
    assert_eq!(
        plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
            .try_count(Aggregate::COUNT, |native| native.expect("native runtime"))
            .expect("SQLite count scope")?,
        1001
    );
    Ok(())
}

fn short_commands_limit(runtime: Runtime) -> Result<(), plan::Error> {
    for (commands, fits) in [
        (&SHORT_WORK_COMMANDS[..2], true),
        (SHORT_WORK_COMMANDS, false),
    ] {
        let target = OpenOptions::new()
            .open_memory(runtime)
            .map_err(plan::Error::Client)?
            .commands(commands)
            .map_err(plan::Error::Client)?;
        let result = plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"));
        if fits {
            result.expect("short command prefix fits the open work budget");
        } else {
            assert!(matches!(
                result,
                Err(plan::Cause::Start(plan::Failure::Install(
                    open::Error::Step(Error::WorkExhausted)
                )))
            ));
        }
    }
    Ok(())
}

fn use_connection_limits(runtime: Runtime) -> Result<(), plan::Error> {
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let dir = Directory::try_with(base, "cartel-sqlite-local-command", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = dir.path().join("catalog.db");
    let target = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(OVERSIZED_COMMANDS)
        .map_err(plan::Error::Client)?;
    let result = plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
        .try_install(|native| native.expect("native runtime"));
    assert!(matches!(result,
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::Sqlite {
                action: Action::Step, code
            })
        ))) if code.primary() == libsqlite3_sys::SQLITE_TOOBIG
    ));
    assert_eq!(
        plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
            .try_count(Compact::COUNT, |native| native.expect("native runtime"))
            .expect("SQLite count scope")?,
        0
    );
    Ok(())
}

fn startup_timeout_releases(runtime: Runtime) -> Result<(), plan::Error> {
    let memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let dir = Directory::try_with(base, "cartel-sqlite-startup-contention", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = dir.path().join("catalog.db");
    assert_eq!(
        plan::Plan::try_new(
            OpenOptions::new()
                .open(runtime, &path)
                .map_err(plan::Error::Client)?
                .commands(STABLE_COMMANDS)
                .map_err(plan::Error::Client)?,
            LIMITS,
            MEMORY
        )
        .and_then(|plan| plan
            .try_count(Stable::COUNT, |native| native.expect("native runtime"))
            .expect("SQLite count scope"))?,
        1
    );
    let held = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?;
    let rival = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(CONTENDED_COMMANDS)
        .map_err(plan::Error::Client)?;
    let yielding = &path;

    plan::Plan::<Stable>::try_new(held, LIMITS, MEMORY)?
        .try_run(|driver, mut conn| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, _) = conn.split();
                let mut tx = native.transaction().await?;
                Stable::INSERT.run::<Command, _>(&mut tx, (), (2_i64, ())).await?;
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
                        let layout = OpenOptions::new().open(runtime, yielding).map_err(plan::Error::Client)
                            .expect("yielding database")
                            .commands(CONTENDED_COMMANDS)
                            .expect("yielding startup commands")
                            .plan::<Commands>(limits, memory)
                            .expect("yielding contention plan");
                        let config = claim::Needs::from_tree(&layout)
                            .and_then(|needs| {
                                needs.apply_to(settings::Config::for_profile::<Throughput>())
                            })
                            .expect("yielding contention resources");
                        let mut reports = Shutdown;
                        let result = ().try_run(
                            config,
                            layout,
                            expected,
                            &mut reports,
                            |expected, stage, core| {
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
                            },
                        );
                        assert!(
                            result.is_ok(),
                            "yielding SQLite scope: {:?}",
                            result.as_ref().err().map(creation::Error::cause),
                        );
                    }
                    let mut limits = LIMITS;
                    limits.work.open.busy.window = time::Duration::from_millis(20);
                    let plan = plan::Plan::<Commands>::try_with(rival, limits, MEMORY, Slots::ZERO);
                    assert!(plan.is_ok(), "contention plan construction failed");
                    let plan = plan.expect("contention plan construction failed");
                    let result = plan.try_install(|native| native.expect("native runtime"));
                    assert!(
                        matches!(result, Err(plan::Cause::Start(plan::Failure::Install(
                        open::Error::Step(Error::RequestTimeout {
                            elapsed,
                            action: Action::Step,
                            code,
                        })
                    ))) if elapsed.phase() == RequestPhase::Contention && code.primary() == 5),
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
        },
        |native| native.expect("native runtime"),
    )
        .expect("command contention scope")?;

    assert!(
        plan::Plan::<Commands>::try_new(
            OpenOptions::new()
                .open(runtime, &path)
                .map_err(plan::Error::Client)?
                .commands(CONTENDED_COMMANDS)
                .map_err(plan::Error::Client)?,
            LIMITS,
            MEMORY
        )
        .expect("SQLite runtime succeeds")
        .try_install(|native| native.expect("native runtime"))
        .is_ok(),
        "SQLite installation succeeds"
    );
    Ok(())
}

fn readonly_reuses_schema(runtime: Runtime) -> Result<(), plan::Error> {
    let base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let dir = Directory::try_with(base, "cartel-sqlite-read-only", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");
    let path = dir.path().join("catalog.db");
    let target = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    plan::Plan::<Stable>::try_new(target, LIMITS, MEMORY)?
        .try_install(|native| native.expect("native runtime"))
        .expect("fresh schema installation succeeds");
    assert_eq!(
        plan::Plan::try_new(
            OpenOptions::new()
                .access(Access::Read)
                .open(runtime, &path)
                .map_err(plan::Error::Client)?,
            LIMITS,
            MEMORY,
        )?
        .try_count(Stable::COUNT, |native| native.expect("native runtime"))
        .expect("SQLite count scope")?,
        1
    );
    Ok(())
}
