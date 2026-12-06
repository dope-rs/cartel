use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, Value, open};
use common::catalog::*;
use dope_fiber::{dope, fiber};
use dope_test::{fibers, harness::support::file::Directory, reclaim::Events};

pub mod common;

#[test]
fn commands() -> Result<(), plan::Error> {
    // SAFETY: this sole test initializes SQLite before native calls and retains every owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    for error in [
        plan::Plan::<InvalidText<false>>::try_memory(runtime, &[], LIMITS, MEMORY).err(),
        plan::Plan::<InvalidText<true>>::try_memory(runtime, &[], LIMITS, MEMORY).err(),
    ] {
        assert!(matches!(
            error,
            Some(plan::Error::Plan(cartel_sqlite::database::Error::Catalog(
                Error::CatalogStatementSql { statement: 1 }
            )))
        ));
    }
    let dir = Directory::try_new("cartel-sqlite-commands", |removed| {
        removed.expect("temporary directory cleanup")
    })
    .expect("temporary path");

    let path = dir.path().join("pure.db");
    let plan = plan::Plan::<Seed>::try_file(runtime, &path, SEED_COMMANDS, LIMITS, MEMORY)?;
    assert!(!path.exists());
    plan.try_install().expect("SQLite installation");
    assert!(path.exists());

    let insert = STAGED_COMMANDS[1].to_owned();
    let commands = [STAGED_COMMANDS[0], insert.as_str(), STAGED_COMMANDS[2]];
    let path = dir.path().join("ordered.db");
    plan::Plan::<Staged>::try_file(runtime, &path, &commands, LIMITS, MEMORY)?
        .try_run(|driver, mut conn| {
            fibers::TEST.try_run(
                driver,
                fiber!('_ => async move {
                    let (mut native, _) = conn.split();
                    let count = Staged::COUNT.run::<Value<i64>, _>(&mut native, (), ()).await?;
                    let sum = Staged::SUM.run::<Value<i64>, _>(&mut native, (), ()).await?;
                    assert_eq!((count, sum), (2, 5));
                    Ok::<(), Error>(())
                }),
            )
        })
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
        assert!(matches!(
            plan::Plan::<Commands>::try_file(runtime, &path, commands, LIMITS, MEMORY)?.try_install(),
            Err(plan::Failure::Install(open::Error::Step(Error::Sqlite { action, code })))
                if action == expected && code.get() == native
        ));
        assert_eq!(
            plan::Plan::try_file(runtime, &path, &[], LIMITS, MEMORY)?
                .try_count(Stable::COUNT)
                .expect("reopen after failure")?,
            count
        );
    }

    for (name, commands, expected) in [
        ("tail.db", TAIL_COMMANDS, 10),
        ("unicode-tail.db", UNICODE_TAIL_COMMANDS, 14),
    ] {
        let path = dir.path().join(name);
        assert!(matches!(
            plan::Plan::<Commands>::try_file(runtime, &path, commands, LIMITS, MEMORY)?.try_install(),
            Err(plan::Failure::Install(open::Error::Step(Error::StatementTail { offset })))
                if offset == expected
        ));
    }
    let mut reports = Events::default();
    let result = plan::Plan::<Malformed>::try_memory(runtime, &[], LIMITS, MEMORY)?
        .try_app(|_| (), &mut reports);
    assert!(matches!(
        result,
        Err(plan::Failure::Install(open::Error::Step(
            Error::StatementTail { offset: 14 }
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

    let path = dir.path().join("empty.db");
    assert!(matches!(
        plan::Plan::<Commands>::try_file(runtime, &path, EMPTY_COMMANDS, LIMITS, MEMORY)?
            .try_install(),
        Err(plan::Failure::Install(open::Error::Step(
            Error::StatementMissing { bytes: 3 }
        )))
    ));
    let path = dir.path().join("parameters.db");
    assert!(matches!(
        plan::Plan::<Commands>::try_file(runtime, &path, PARAMETER_COMMANDS, LIMITS, MEMORY)?
            .try_install(),
        Err(plan::Failure::Install(open::Error::Step(
            Error::ParameterCount {
                expected: 0,
                actual: 1
            }
        )))
    ));
    let path = dir.path().join("columns.db");
    assert!(matches!(
        plan::Plan::<Commands>::try_file(runtime, &path, ROW_COMMANDS, LIMITS, MEMORY)?
            .try_install(),
        Err(plan::Failure::Install(open::Error::Step(
            Error::ColumnCount {
                expected: 0,
                actual: 1
            }
        )))
    ));

    for (index, commands) in FORBIDDEN_COMMANDS.iter().enumerate() {
        let path = dir.path().join(format!("authorization-{index}.db"));
        assert!(matches!(
            plan::Plan::<Commands>::try_file(runtime, &path, commands, LIMITS, MEMORY)?.try_install(),
            Err(plan::Failure::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code })))
                if code.primary() == libsqlite3_sys::SQLITE_AUTH
        ));
    }
    assert!(matches!(
        plan::Plan::<Unauthorized>::try_memory(runtime, &[], LIMITS, MEMORY)?.try_install(),
        Err(plan::Failure::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code })))
            if code.get() == libsqlite3_sys::SQLITE_AUTH
    ));
    Ok(())
}
