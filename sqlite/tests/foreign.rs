use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, OpenOptions, database, open};
use common::{catalog, engine::foreign::*};
use dope_test::{fibers, harness::support::file::Directory};
use libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY;
use std::env;

pub mod common;

#[test]
fn foreign_key_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once and retains every native owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let memory = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(RELATIONS_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert_relations(memory)?;

    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-foreign-connections",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("relations.db");
    assert_relations(
        catalog::open(runtime, &path)?
            .commands(RELATIONS_COMMANDS)
            .map_err(plan::Error::Client)?,
    )?;
    plan::Plan::<Relations>::try_new(catalog::open(runtime, &path)?, LIMITS, MEMORY)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, _) = connection.split();
                assert!(matches!(
                    Relations::INSERT_CHILD.execute(&mut native, (3_i64, (8_i64, ()))).await,
                    Err(Error::Sqlite { action: Action::Step, code })
                        if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
                ));
                assert_eq!(Relations::COUNT_CHILDREN.value::<i64, _>(&mut native, ()).await?, 1);
                Ok::<(), Error>(())
            }))
        })
        .expect("reopened foreign key scope")?;

    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-foreign-commands",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("relations.db");
    let target = catalog::open(runtime, &path)?
        .commands(BROKEN_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Relations>::try_new(target, LIMITS, MEMORY)?.try_install(),
        Err(plan::Failure::Install(open::Error::Step(
            Error::Sqlite { action: Action::Step, code }
        ))) if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
    ));
    assert_eq!(
        plan::Plan::<Relations>::try_new(catalog::open(runtime, &path)?, LIMITS, MEMORY)?
            .try_count(Relations::COUNT_CHILDREN)
            .expect("SQLite count scope")?,
        0
    );
    Ok(())
}

fn assert_relations(db: database::Target<'_>) -> Result<(), plan::Error> {
    plan::Plan::<Relations>::try_new(db, LIMITS, MEMORY)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
                let (mut native, _) = connection.split();
                Relations::INSERT_PARENT.execute(&mut native, (7_i64, ())).await?;
                Relations::INSERT_CHILD.execute(&mut native, (1_i64, (7_i64, ()))).await?;
                assert!(matches!(
                    Relations::INSERT_CHILD.execute(&mut native, (2_i64, (8_i64, ()))).await,
                    Err(Error::Sqlite { action: Action::Step, code })
                        if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
                ));
                assert_eq!(Relations::COUNT_CHILDREN.value::<i64, _>(&mut native, ()).await?, 1);
                Ok::<(), Error>(())
            }))
        })
        .expect("foreign key scope")
}
