use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, Value, open};
use common::catalog::*;
use dope_test::{fibers, harness::support::file::Directory, reclaim::Events};
use std::path::Path;

pub mod common;

#[test]
fn commands() -> Result<(), plan::Error> {
    // SAFETY: this sole test initializes SQLite before native calls and retains every owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let dir = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "cartel-sqlite-commands",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");

    let path = dir.path().join("pure.db");
    let target = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(SEED_COMMANDS)
        .map_err(plan::Error::Client)?;
    let plan = plan::Plan::<Seed>::try_new(target, LIMITS, MEMORY)?;
    assert!(!path.exists());
    plan.try_install(|native| native.expect("native runtime"))
        .expect("SQLite installation");
    assert!(path.exists());

    let insert = STAGED_COMMANDS[1].to_owned();
    let commands = [STAGED_COMMANDS[0], insert.as_str(), STAGED_COMMANDS[2]];
    let target = OpenOptions::new()
        .open(runtime, &dir.path().join("ordered.db"))
        .map_err(plan::Error::Client)?
        .commands(&commands)
        .map_err(plan::Error::Client)?;
    plan::Plan::<Staged>::try_new(target, LIMITS, MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                    driver,
                    dope_fiber::fiber!('_ => async move {
                        let (mut native, _) = conn.split();
                        let count = Staged::COUNT.run::<Value<i64>, _>(&mut native, (), ()).await?;
                        let sum = Staged::SUM.run::<Value<i64>, _>(&mut native, (), ()).await?;
                        assert_eq!((count, sum), (2, 5));
                        Ok::<(), Error>(())
                    }),
                )
            },
            |native| native.expect("native runtime"),
        )
        .expect("ordered commands")?;

    for (name, commands, expected, native, count) in [
        (
            "prepare.db",
            BROKEN_COMMANDS,
            Action::Prepare,
            libsqlite3_sys::SQLITE_ERROR,
            0,
        ),
        (
            "step.db",
            DUPLICATE_COMMANDS,
            Action::Step,
            libsqlite3_sys::SQLITE_CONSTRAINT_PRIMARYKEY,
            1,
        ),
    ] {
        let path = dir.path().join(name);
        let target = OpenOptions::new()
            .open(runtime, &path)
            .map_err(plan::Error::Client)?
            .commands(commands)
            .map_err(plan::Error::Client)?;
        assert!(matches!(
            plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?.try_install(
                |native| native.expect("native runtime"),
            ),
            Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(Error::Sqlite { action, code }))))
                if action == expected && code.get() == native
        ));
        assert_eq!(
            plan::Plan::try_file(runtime, &path, LIMITS, MEMORY)?
                .try_count(Stable::COUNT, |native| native.expect("native runtime"))
                .expect("reopen after failure")?,
            count
        );
    }

    for (name, commands, expected) in [
        ("tail.db", TAIL_COMMANDS, 10),
        ("unicode-tail.db", UNICODE_TAIL_COMMANDS, 14),
    ] {
        let target = OpenOptions::new()
            .open(runtime, &dir.path().join(name))
            .map_err(plan::Error::Client)?
            .commands(commands)
            .map_err(plan::Error::Client)?;
        assert!(matches!(
            plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?.try_install(
                |native| native.expect("native runtime"),
            ),
            Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(Error::StatementTail { offset }))))
                if offset == expected
        ));
    }
    let target = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    let mut reports = Events::default();
    let result = plan::Plan::<Malformed>::try_new(target, LIMITS, MEMORY)?.try_app(
        |_| (),
        &mut reports,
        |native| native.expect("native runtime"),
    );
    assert!(matches!(
        result,
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::StatementTail { offset: 14 })
        )))
    ));
    assert!(
        reports.0.is_empty(),
        "catalog failure precedes application publication"
    );

    let path = dir.path().join("nul.db");
    assert!(matches!(
        OpenOptions::new()
            .open(runtime, &path)
            .map_err(plan::Error::Client)?
            .commands(NUL_COMMANDS),
        Err(Error::StatementNul { offset: 6 })
    ));
    assert!(!path.exists());

    let target = OpenOptions::new()
        .open(runtime, &dir.path().join("empty.db"))
        .map_err(plan::Error::Client)?
        .commands(EMPTY_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"),),
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::StatementMissing { bytes: 3 })
        )))
    ));
    let target = OpenOptions::new()
        .open(runtime, &dir.path().join("parameters.db"))
        .map_err(plan::Error::Client)?
        .commands(PARAMETER_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"),),
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::ParameterCount {
                expected: 0,
                actual: 1
            })
        )))
    ));
    let target = OpenOptions::new()
        .open(runtime, &dir.path().join("columns.db"))
        .map_err(plan::Error::Client)?
        .commands(ROW_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?
            .try_install(|native| native.expect("native runtime"),),
        Err(plan::Cause::Start(plan::Failure::Install(
            open::Error::Step(Error::ColumnCount {
                expected: 0,
                actual: 1
            })
        )))
    ));

    for (index, commands) in FORBIDDEN_COMMANDS.iter().enumerate() {
        let target = OpenOptions::new()
            .open(
                runtime,
                &dir.path().join(format!("authorization-{index}.db")),
            )
            .map_err(plan::Error::Client)?
            .commands(commands)
            .map_err(plan::Error::Client)?;
        assert!(matches!(
            plan::Plan::<Commands>::try_new(target, LIMITS, MEMORY)?.try_install(
                |native| native.expect("native runtime"),
            ),
            Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code }))))
                if code.primary() == libsqlite3_sys::SQLITE_AUTH
        ));
    }
    let target = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Unauthorized>::try_new(target, LIMITS, MEMORY)?.try_install(
            |native| native.expect("native runtime"),
        ),
        Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code }))))
            if code.get() == libsqlite3_sys::SQLITE_AUTH
    ));
    Ok(())
}
