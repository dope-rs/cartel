#[derive(sqlite::Table)]
pub struct Item {
    pub id: i64,
}

#[sqlite::queries]
impl Item {
    fn one() -> i64 {
        "SELECT 1"
    }
}

#[test]
fn uri() -> Result<(), sqlite::Error> {
    use dope_test::Dir;
    use sqlite::Config;
    use std::{
        env::{current_dir, set_current_dir},
        path::{Path, PathBuf},
    };
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "uri");
    let home = current_dir().expect("directory");
    set_current_dir(&*dir).expect("directory");
    // SAFETY: nobody has used SQLite in this process yet
    let code = unsafe {
        use libsqlite3_sys::{SQLITE_CONFIG_URI, sqlite3_config};
        sqlite3_config(SQLITE_CONFIG_URI, 1)
    };
    assert_eq!(code, 0);
    let name = "file:plain?mode=memory";
    let db = Config::from(PathBuf::from(name)).stage::<Item>()?;
    assert_eq!(Item::one().run(&db)?, 1);
    assert!(Path::new(name).is_file(), "another file was opened");
    set_current_dir(home).expect("directory");
    Ok(())
}
