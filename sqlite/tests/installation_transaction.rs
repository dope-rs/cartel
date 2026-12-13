use cartel_sqlite::{Action, Entry, Error, runtime::Runtime};
use common::{
    Sealed as _,
    catalog::{ITEMS_TABLE, LIMITS, MEMORY},
    plan,
};

pub mod common;

const DEFERRED_SCHEMA: &[&str] = &[
    ITEMS_TABLE,
    "CREATE TABLE child (id REFERENCES items DEFERRABLE INITIALLY DEFERRED)",
];

const ORPHAN_COMMANDS: &[&str] = &["INSERT INTO child VALUES (9)"];

const ADOPTED_COMMANDS: &[&str] = &[ORPHAN_COMMANDS[0], "INSERT INTO items VALUES (9)"];

cartel_sqlite::sqlite_database! {
    #[catalog(version = 1, from_zero = DEFERRED_SCHEMA)]
    pub struct Deferred;
    const COUNT: Entry = Entry::new("SELECT count(*) FROM child", 0, 1);
}

#[test]
fn commit_failure_rollback() -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-installation")?;
    let runtime = Runtime::setup(&[])?;
    let path = dir.path().join("deferred.db");
    assert!(matches!(
        plan::Plan::<Deferred>::try_file(runtime, &path, ORPHAN_COMMANDS, LIMITS, MEMORY)?.try_rejected()?,
        Error::Sqlite { action: Action::Step, code }
            if code.get() == libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY
    ));
    for (commands, expected) in [(&[][..], 0), (ADOPTED_COMMANDS, 1)] {
        let plan = plan::Plan::try_file(runtime, &path, commands, LIMITS, MEMORY)?;
        assert_eq!(
            plan.try_count("deferred foreign key", Deferred::COUNT)?,
            expected
        );
    }
    Ok(())
}
