use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Command, Error, Value, open};
use common::engine::foreign::*;
use dope_fiber::{dope, fiber};
use dope_test::fibers;
use libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY;

pub mod common;

#[test]
fn foreign_key_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once and retains every native owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    let database = plan::Plan::try_memory(runtime, RELATIONS_COMMANDS, LIMITS, MEMORY)?;
    assert_relations(database, false, 0)?;

    let dir = common::Shutdown::try_dir("cartel-sqlite-foreign-connections")?;
    let path = dir.path().join("relations.db");
    let database = plan::Plan::try_file(runtime, &path, RELATIONS_COMMANDS, LIMITS, MEMORY)?;
    assert_relations(database, true, 1)?;
    assert_relations(
        plan::Plan::try_file(runtime, &path, &[], LIMITS, MEMORY)?,
        false,
        1,
    )?;

    let path = dir.path().join("broken.db");
    assert!(matches!(
        plan::Plan::<Relations>::try_file(runtime, &path, BROKEN_COMMANDS, LIMITS, MEMORY)?.try_install()?,
        Err(open::RunError::Install(open::Error::Step(
            Error::Sqlite { action: Action::Step, code }
        ))) if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
    ));
    assert_eq!(
        plan::Plan::<Relations>::try_file(runtime, &path, &[], LIMITS, MEMORY)?
            .try_count("SQLite count scope", Relations::COUNT_CHILDREN)?,
        0
    );
    Ok(())
}

fn assert_relations(
    plan: plan::Plan<'_, Relations>,
    seed: bool,
    expected: i64,
) -> Result<(), plan::Error> {
    plan.try_run("foreign key scope", |driver, conn| {
        fibers::TEST.try_run(
            driver,
            fiber!('_ => async move {
                if seed {
                    Relations::INSERT_PARENT.run::<Command, _>(&conn, (), (7_i64, ())).await?;
                    Relations::INSERT_CHILD.run::<Command, _>(&conn, (), (1_i64, (7_i64, ()))).await?;
                }
                assert!(matches!(
                    Relations::INSERT_CHILD.run::<Command, _>(&conn, (), (2_i64, (8_i64, ()))).await,
                    Err(Error::Sqlite { action: Action::Step, code })
                        if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
                ));
                let count = Relations::COUNT_CHILDREN.run::<Value<i64>, _>(&conn, (), ()).await?;
                assert_eq!(count, expected);
                Ok::<(), Error>(())
            }),
        )
    })
}
