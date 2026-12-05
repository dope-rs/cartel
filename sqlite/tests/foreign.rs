use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Command, Error, OpenOptions, Value, open};
use common::engine::foreign::*;
use dope_test::{fibers, harness::support::file::Directory};
use libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY;
use std::env;

pub mod common;

#[test]
fn foreign_key_contracts() -> Result<(), plan::Error> {
    let memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    // SAFETY: this binary installs SQLite once and retains every native owner locally.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    assert_relations(plan::Plan::<Relations>::try_memory(
        runtime,
        RELATIONS_COMMANDS,
        LIMITS,
        memory,
    )?)?;

    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-foreign-connections",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("relations.db");
    assert_relations(plan::Plan::try_new(
        OpenOptions::new()
            .open(runtime, &path)
            .map_err(plan::Error::Client)?
            .commands(RELATIONS_COMMANDS)
            .map_err(plan::Error::Client)?,
        LIMITS,
        memory,
    )?)?;
    plan::Plan::<Relations>::try_file(runtime, &path, LIMITS, memory)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                let (mut native, _) = conn.split();
                assert!(matches!(
                    Relations::INSERT_CHILD.run::<Command, _>(&mut native, (), (3_i64, (8_i64, ()))).await,
                    Err(Error::Sqlite { action: Action::Step, code })
                        if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
                ));
                assert_eq!(Relations::COUNT_CHILDREN.run::<Value<i64>, _>(&mut native, (), ()).await?, 1);
                Ok::<(), Error>(())
            }),
        )
            },
            |native| native.expect("native runtime"),
        )
        .expect("reopened foreign key scope")?;

    let dir = Directory::try_with(
        &env::temp_dir(),
        "cartel-sqlite-foreign-commands",
        |removed| removed.expect("temporary directory cleanup"),
    )
    .expect("temporary path");
    let path = dir.path().join("relations.db");
    let target = OpenOptions::new()
        .open(runtime, &path)
        .map_err(plan::Error::Client)?
        .commands(BROKEN_COMMANDS)
        .map_err(plan::Error::Client)?;
    assert!(matches!(
        plan::Plan::<Relations>::try_new(target, LIMITS, memory)?.try_install(
            |native| native.expect("native runtime"),
        ),
        Err(plan::Cause::Start(plan::Failure::Install(open::Error::Step(
            Error::Sqlite { action: Action::Step, code }
        )))) if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
    ));
    assert_eq!(
        plan::Plan::<Relations>::try_file(runtime, &path, LIMITS, memory)?
            .try_count(Relations::COUNT_CHILDREN, |native| native
                .expect("native runtime"))
            .expect("SQLite count scope")?,
        0
    );
    Ok(())
}

fn assert_relations(plan: plan::Plan<'_, Relations>) -> Result<(), plan::Error> {
    plan.try_run(
        |driver, mut conn| {
            fibers::TEST.try_run(
            driver,
            dope_fiber::fiber!('_ => async move {
                let (mut native, _) = conn.split();
                Relations::INSERT_PARENT.run::<Command, _>(&mut native, (), (7_i64, ())).await?;
                Relations::INSERT_CHILD.run::<Command, _>(&mut native, (), (1_i64, (7_i64, ()))).await?;
                assert!(matches!(
                    Relations::INSERT_CHILD.run::<Command, _>(&mut native, (), (2_i64, (8_i64, ()))).await,
                    Err(Error::Sqlite { action: Action::Step, code })
                        if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY
                ));
                assert_eq!(Relations::COUNT_CHILDREN.run::<Value<i64>, _>(&mut native, (), ()).await?, 1);
                Ok::<(), Error>(())
            }),
        )
        },
        |native| native.expect("native runtime"),
    )
    .expect("foreign key scope")
}
