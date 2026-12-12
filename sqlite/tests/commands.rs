use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, Value, open};
use common::catalog::*;
use dope_fiber::{dope, fiber};
use dope_test::{fibers, reclaim::Events};
use std::path::Path;

pub mod common;

#[test]
fn commands() -> Result<(), plan::Error> {
    // SAFETY: this sole test initializes SQLite before native calls and retains every owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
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
    let dir = common::Shutdown::try_dir("cartel-sqlite-commands")?;

    let insert = STAGED_COMMANDS[1].to_owned();
    let commands = [STAGED_COMMANDS[0], insert.as_str(), STAGED_COMMANDS[2]];
    let path = dir.path().join("ordered.db");
    let plan = plan::Plan::<Staged>::try_file(runtime, &path, &commands, LIMITS, MEMORY)?;
    assert!(!path.exists());
    plan.try_run("ordered commands", |driver, conn| {
        fibers::TEST.try_run(
            driver,
            fiber!('_ => async move {
                let totals = Staged::TOTALS.run::<Value<(i64, i64)>, _>(&conn, (), ()).await?;
                assert_eq!(totals, (2, 5));
                Ok::<(), Error>(())
            }),
        )
    })?;
    assert!(path.exists());

    let rejected = |path: &Path, sql: &[&str]| -> Result<_, plan::Error> {
        let plan = plan::Plan::<Commands>::try_file(runtime, path, sql, LIMITS, MEMORY)?;
        match plan.try_install()? {
            Err(open::RunError::Install(open::Error::Step(error))) => Ok(error),
            other => panic!("unexpected command installation at {path:?}: {other:?}"),
        }
    };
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
            rejected(&path, commands)?,
            Error::Sqlite { action, code } if action == expected && code.get() == native
        ));
        assert_eq!(
            plan::Plan::try_file(runtime, &path, &[], LIMITS, MEMORY)?
                .try_count("reopen after failure", Stable::COUNT)?,
            count
        );
    }

    assert!(matches!(
        rejected(&dir.path().join("unicode-tail.db"), UNICODE_TAIL_COMMANDS)?,
        Error::StatementTail { offset: 14 }
    ));
    let mut reports = Events::default();
    let result = plan::Plan::<Malformed>::try_memory(runtime, &[], LIMITS, MEMORY)?
        .try_app(|_| (), &mut reports)?;
    assert!(matches!(
        result,
        Err(open::RunError::Install(open::Error::Step(
            Error::StatementTail { offset: 14 }
        )))
    ));
    reports.assert_empty();

    let path = dir.path().join("nul.db");
    assert!(matches!(
        OpenOptions::new()
            .open(runtime, &path)?
            .commands(NUL_COMMANDS),
        Err(Error::StatementNul { offset: 6 })
    ));
    assert!(!path.exists());

    assert!(matches!(
        rejected(&dir.path().join("empty.db"), EMPTY_COMMANDS)?,
        Error::StatementMissing { bytes: 3 }
    ));
    assert!(matches!(
        rejected(&dir.path().join("parameters.db"), PARAMETER_COMMANDS)?,
        Error::ParameterCount {
            expected: 0,
            actual: 1
        }
    ));
    assert!(matches!(
        rejected(&dir.path().join("columns.db"), ROW_COMMANDS)?,
        Error::ColumnCount {
            expected: 0,
            actual: 1
        }
    ));

    for (index, commands) in FORBIDDEN_COMMANDS.iter().enumerate() {
        let path = dir.path().join(format!("authorization-{index}.db"));
        assert!(matches!(
            rejected(&path, commands)?, Error::Sqlite { action: Action::Prepare, code }
                if code.primary() == libsqlite3_sys::SQLITE_AUTH
        ));
    }
    assert!(matches!(
        plan::Plan::<Unauthorized>::try_memory(runtime, &[], LIMITS, MEMORY)?.try_install()?,
        Err(open::RunError::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code })))
            if code.get() == libsqlite3_sys::SQLITE_AUTH
    ));
    Ok(())
}
