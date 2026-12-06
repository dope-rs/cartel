use cartel_sqlite::{Action, Error, open, runtime};
use common::{
    catalog::{LIMITS, MEMORY, Stable},
    plan,
};
use dope_core::executor::Build as _;
use dope_test::harness::support::file::Directory;

pub mod common;

#[test]
fn owns_completion() -> Result<(), plan::Error> {
    let dir = Directory::try_new("cartel-installation", |outcome| outcome.expect("directory"))
        .expect("path");
    // SAFETY: this binary owns SQLite from before initialization until all installations close.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let path = dir.path().join("owned.db");
    for attempt in 0..4 {
        let (storage, config) =
            plan::Plan::<Stable>::try_file(runtime, &path, &[], LIMITS, MEMORY)?.into_parts();
        let mut report = open::Completion::new();
        ().run(config, storage, &mut report, &mut common::Shutdown, |report, storage, core| {
            let install = core.drive(storage.pinned().begin(report)).expect("begin driver").expect("begin");
            let (install, version) = install.integer("PRAGMA MAIN.USER_VERSION").expect("read version");
            assert_eq!(version, 0);
            let install = install.execute("CREATE TABLE items(id INTEGER PRIMARY KEY)", ()).expect("create")
                .execute("PRAGMA main.user_version=1", ()).expect("stamp");
            match attempt {
                0 => drop(install),
                1 => assert!(matches!(install.execute("COMMIT", ()), Err(Error::Sqlite { action: Action::Prepare, code })
                    if code.get() == libsqlite3_sys::SQLITE_AUTH)),
                2 => {
                    let install = install.execute("CREATE TABLE child(id REFERENCES items DEFERRABLE INITIALLY DEFERRED)", ()).expect("child")
                        .execute("INSERT INTO child VALUES(9)", ()).expect("deferred insert");
                    assert!(matches!(core.drive(install.install()).expect("driver"),
                        Err(open::Error::Step(Error::Sqlite {action: Action::Step, code}))
                            if code.get() == libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY));
                }
                _ => {
                    let install = install.execute("CREATE TABLE data(value BLOB)", ()).expect("blob table");
                    let (install, empty) = install.first_blob("SELECT value FROM data").expect("empty");
                    assert!(empty.is_none());
                    let install = install.execute("INSERT INTO data VALUES(?1)", (&b"ok"[..], ())).expect("bind");
                    let (install, bytes) = install.first_blob("SELECT value FROM data").expect("read blob");
                    assert_eq!(bytes.as_deref(), Some(b"ok".as_slice()));
                    let (install, count) = install.integer("SELECT count(*) FROM pragma_table_info('items')").expect("columns");
                    assert_eq!(count, 1);
                    core.drive(install.install()).expect("drive").expect("commit");
                }
            }
        }, |result| result.expect("driver scope"));
        report.take().expect("native cleanup");
    }
    Ok(())
}
