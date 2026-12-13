use crate::common::{self, Probe as _, Sealed as _, plan};
use cartel_sqlite::runtime::Runtime;
use cartel_sqlite::{Action, Command, Error, Value};
use common::{catalog, engine::foreign::*};
use dope_fiber::fiber;
use dope_test::turn;
use libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY;

#[test]
fn checks_keys() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::foreign::checks_keys").expect("child") {
        return Ok(());
    }
    let rt = Runtime::setup(&[])?;
    let db = plan::Plan::try_memory(rt, RELATIONS_COMMANDS, LIMITS, MEMORY)?;
    assert_relations(db, false, 0)?;

    let dir = common::Shutdown::try_dir("cartel-sqlite-foreign-connections")?;
    let path = dir.path().join("relations.db");
    let db = plan::Plan::try_file(rt, &path, RELATIONS_COMMANDS, LIMITS, MEMORY)?;
    assert_relations(db, true, 1)?;
    assert_relations(
        plan::Plan::try_file(rt, &path, &[], LIMITS, MEMORY)?,
        false,
        1,
    )?;

    let path = dir.path().join("broken.db");
    let broken = plan::Plan::<Relations>::try_file(rt, &path, BROKEN_COMMANDS, LIMITS, MEMORY)?;
    assert_key(broken.try_rejected()?);
    let reopened = plan::Plan::try_file(rt, &path, &[], LIMITS, MEMORY)?;
    assert_eq!(
        reopened.try_count("autocommit", Relations::COUNT_CHILDREN)?,
        0
    );

    let path = dir.path().join("deferred.db");
    let (limits, mem) = (catalog::LIMITS, catalog::MEMORY);
    let deferred = plan::Plan::<Deferred>::try_file(rt, &path, &ADOPTED[..1], limits, mem)?;
    assert_key(deferred.try_rejected()?);
    for (cmds, expected) in [(&[][..], 0), (ADOPTED, 1)] {
        let plan = plan::Plan::try_file(rt, &path, cmds, limits, mem)?;
        assert_eq!(
            plan.try_count("deferred foreign key", Deferred::COUNT)?,
            expected
        );
    }
    Ok(())
}

#[track_caller]
fn assert_key(error: Error) {
    assert!(
        matches!(error, Error::Sqlite { action: Action::Step, code }
            if code.get() == SQLITE_CONSTRAINT_FOREIGNKEY),
        "{error:?}"
    );
}

fn assert_relations(
    plan: plan::Plan<'_, Relations>,
    seed: bool,
    expected: i64,
) -> Result<(), plan::Error> {
    plan.try_run("foreign key scope", |drv, conn| {
        turn::TEST.try_run(
            drv,
            fiber!('_ => async move {
                if seed {
                    Relations::INSERT_PARENT.run::<Command, _>(&conn, (), (7_i64, ())).await?;
                    Relations::INSERT_CHILD.run::<Command, _>(&conn, (), (1_i64, (7_i64, ()))).await?;
                }
                let insert = Relations::INSERT_CHILD.run::<Command, _>(&conn, (), (2_i64, (8_i64, ())));
                assert_key(insert.await.err().expect("orphan child"));
                let count = Relations::COUNT_CHILDREN.run::<Value<i64>, _>(&conn, (), ()).await?;
                assert_eq!(count, expected);
                Ok::<(), Error>(())
            }),
        )
    })
}
