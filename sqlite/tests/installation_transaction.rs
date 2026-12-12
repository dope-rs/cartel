use cartel_sqlite::{Action, Entry, Error, open, runtime};
use common::{
    catalog::{LIMITS, MEMORY},
    plan,
};

pub mod common;

const DEFERRED_SCHEMA: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY)",
    "CREATE TABLE child (id REFERENCES items DEFERRABLE INITIALLY DEFERRED)",
];

const ORPHAN_COMMANDS: &[&str] = &["INSERT INTO child VALUES (9)"];

const ADOPTED_COMMANDS: &[&str] = &[
    "INSERT INTO child VALUES (9)",
    "INSERT INTO items VALUES (9)",
];

cartel_sqlite::sqlite_database! {
    #[catalog(version = 1, from_zero = DEFERRED_SCHEMA)]
    pub struct Deferred;
    const COUNT: Entry = Entry::new("SELECT count(*) FROM child", 0, 1);
}

#[test]
fn commit_failure_rollback() -> Result<(), plan::Error> {
    let dir = common::Shutdown::try_dir("cartel-installation")?;
    // SAFETY: this binary owns SQLite from before initialization until all installations close.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    let path = dir.path().join("deferred.db");
    assert!(matches!(
        plan::Plan::<Deferred>::try_file(runtime, &path, ORPHAN_COMMANDS, LIMITS, MEMORY)?.try_install()?,
        Err(open::RunError::Install(open::Error::Step(
            Error::Sqlite { action: Action::Step, code }
        ))) if code.get() == libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY
    ));
    assert_eq!(
        plan::Plan::<Deferred>::try_file(runtime, &path, &[], LIMITS, MEMORY)?
            .try_count("schema, version and orphan rolled back", Deferred::COUNT)?,
        0
    );
    assert_eq!(
        plan::Plan::<Deferred>::try_file(runtime, &path, ADOPTED_COMMANDS, LIMITS, MEMORY)?
            .try_count("deferred constraint satisfied at commit", Deferred::COUNT)?,
        1
    );
    Ok(())
}
