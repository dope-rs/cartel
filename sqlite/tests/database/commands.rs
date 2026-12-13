use crate::common::{self, Probe as _, Sealed as _, plan};
use cartel_sqlite::runtime::Runtime;
use cartel_sqlite::{Action, Error, OpenOptions, Value, open};
use common::catalog::*;
use dope_test::{reclaim::Events, turn};
use std::path::Path;

#[test]
fn commands() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::commands::commands").expect("child") {
        return Ok(());
    }
    let runtime = Runtime::setup(&[])?;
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
    let totals = plan.try_run("ordered commands", |driver, conn| {
        turn::TEST.try_run(
            driver,
            Staged::TOTALS.run::<Value<(i64, i64)>, _>(&conn, (), ()),
        )
    })?;
    assert_eq!(totals, (2, 5));
    assert!(path.exists());

    let rejected = |path: &Path, sql: &[&str]| {
        plan::Plan::<Commands>::try_file(runtime, path, sql, LIMITS, MEMORY)?.try_rejected()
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

    for &sql in EMPTY_SQL {
        assert!(matches!(
            rejected(&dir.path().join("empty.db"), &[sql])?,
            Error::StatementMissing { bytes } if bytes == sql.len()
        ));
    }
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
        plan::Plan::<Unauthorized>::try_memory(runtime, &[], LIMITS, MEMORY)?.try_rejected()?,
        Error::Sqlite { action: Action::Prepare, code }
            if code.get() == libsqlite3_sys::SQLITE_AUTH
    ));
    Ok(())
}
