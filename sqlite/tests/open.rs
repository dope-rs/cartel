pub mod common;

#[derive(sqlite::Table)]
#[table("items")]
pub struct Item {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE items(id INTEGER PRIMARY KEY)",
    "INSERT INTO items VALUES(9)",
])])]
impl Item {
    fn add(id: i64) -> u64 {
        "INSERT INTO items VALUES($1)"
    }

    fn sum() -> i64 {
        "SELECT sum(id) FROM items"
    }
}

#[derive(sqlite::Table)]
pub struct Probe {
    id: i64,
}

#[sqlite::queries]
impl Probe {
    fn look() -> (i64, i64) {
        "SELECT user_version, (SELECT count(*) FROM sqlite_schema WHERE name='items') FROM pragma_user_version"
    }

    fn settings() -> (String, i64, i64, i64, i64) {
        "SELECT * FROM pragma_journal_mode,pragma_foreign_keys,pragma_synchronous,pragma_cache_size,pragma_journal_size_limit"
    }
}

/// the version of the file, and whether its table is there
fn check(config: &sqlite::Config, version: i64, tables: i64) -> Result<(), sqlite::Error> {
    let config = sqlite::Config::from(config.path.clone());
    let found = Probe::look().run(&config.stage::<Probe>()?)?;
    assert_eq!(found, (version, tables));
    Ok(())
}

#[test]
fn reopen() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("reopen");
    let staged = config.stage::<Item>()?;
    assert_eq!(Item::add(5).run(&staged)?, 1);
    staged.commit()?;
    config.options.access = sqlite::Access::ReadWrite;
    assert_eq!(Item::sum().run(&config.stage::<Item>()?)?, 14);
    check(&config, 1, 1)
}

#[derive(sqlite::Table)]
#[table("items")]
pub struct Broken {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &["CREATE TABLE items(id INTEGER PRIMARY KEY)"])])]
impl Broken {
    fn bad() -> i64 {
        "SELECT missing FROM items"
    }
}

#[test]
fn rollback() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("rollback");
    let end = config.stage::<Broken>().err();
    assert_eq!(
        end.expect("a column that is not there").to_string(),
        "the program does not fit its database in 1 place\nBroken.bad: no such column: missing\n    SELECT missing FROM items"
    );
    check(&config, 0, 0)
}

#[test]
fn reader() -> Result<(), sqlite::Error> {
    use libsqlite3_sys::SQLITE_READONLY;
    let (_dir, mut config) = common::file("reader");
    config.stage::<Probe>()?.commit()?;
    config.options.access = sqlite::Access::ReadOnly;
    config.options.journal_mode = sqlite::JournalMode::Wal(sqlite::Bytes::fixed::<4096>());
    let end = config.stage::<Item>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Version(0))), "{end:?}");
    let file = sqlite::Config::from(config.path.clone());
    file.stage::<Item>()?.commit()?;
    let staged = config.stage::<Item>()?;
    assert_eq!(Item::sum().run(&staged)?, 9);
    let end = Item::add(1).run(&staged);
    assert!(
        matches!(&end, Err(sqlite::Error::Database(e)) if e.code == SQLITE_READONLY),
        "{end:?}"
    );
    Ok(())
}

#[test]
fn race() -> Result<(), sqlite::Error> {
    use std::thread;
    let (_dir, config) = common::file("race");
    let open = || config.stage::<Item>()?.commit();
    thread::scope(|scope| {
        let other = scope.spawn(open);
        open()?;
        other.join().expect("the other")
    })?;
    check(&config, 1, 1)
}

#[test]
fn paths() {
    use libsqlite3_sys::SQLITE_NOTADB;
    use std::{fs::write, path::PathBuf};
    let (dir, mut config) = common::file("paths");
    config.options.access = sqlite::Access::ReadWrite;
    let folder = sqlite::Config::from(PathBuf::from(&*dir));
    for config in [&config, &folder] {
        use sqlite::Action;
        let end = config.stage::<Item>().map(drop);
        assert!(
            matches!(&end, Err(sqlite::Error::Database(e)) if e.action == Action::Open),
            "{end:?}"
        );
    }
    for bad in ["", ":memory:", "bad\0path"] {
        let end = sqlite::Config::from(PathBuf::from(bad)).stage::<Item>();
        assert!(matches!(end.err(), Some(sqlite::Error::Path)), "{bad:?}");
    }
    write(&config.path, [0xff; 512]).expect("write invalid database");
    let end = config.stage::<Item>().map(drop);
    assert!(
        matches!(&end, Err(sqlite::Error::Database(e)) if e.code & 255 == SQLITE_NOTADB),
        "{end:?}"
    );
}

#[test]
fn readonly() -> Result<(), sqlite::Error> {
    use std::fs::{metadata, set_permissions};
    let (_dir, config) = common::file("readonly");
    config.stage::<Item>()?.commit()?;
    let mut mode = metadata(&config.path).expect("file created").permissions();
    mode.set_readonly(true);
    set_permissions(&config.path, mode).expect("make read-only");
    let end = config.stage::<Item>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Readonly)), "{end:?}");
    Ok(())
}

#[test]
fn default() -> Result<(), sqlite::Error> {
    const EXTRA: i64 = 3;
    let (_dir, config) = common::file("default");
    let found = Probe::settings().run(&config.stage::<Probe>()?)?;
    assert_eq!(found, ("delete".into(), 1, EXTRA, -8192, 0));
    Ok(())
}

#[test]
fn journal() -> Result<(), sqlite::Error> {
    use sqlite::{Options, Synchronous};
    use std::time::{Duration, Instant};
    let (dir, mut config) = common::file("journal");
    config.options = Options {
        journal_mode: sqlite::JournalMode::Wal(sqlite::Bytes::fixed::<65536>()),
        synchronous: Synchronous::Normal,
        mmap_size: sqlite::Bytes::fixed::<1048576>(),
        cache_size: sqlite::Bytes::fixed::<4096>(),
        ..Options::default()
    };
    let staged = config.stage::<Probe>()?;
    let found = Probe::settings().run(&staged)?;
    assert_eq!(found, ("wal".into(), 1, 1, -4, 65536));
    let mut other = sqlite::Config::from(config.path.clone());
    other.limits.busy_timeout = Duration::from_millis(4);
    let start = Instant::now();
    let end = other.stage::<Probe>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
    assert!(start.elapsed() >= other.limits.busy_timeout);
    let log = dir.join("x.db-wal");
    assert!(log.exists());
    drop(staged);
    assert!(!log.exists());
    Ok(())
}

#[test]
fn sizes() {
    assert!(sqlite::Bytes::try_from(1u64 << 63).is_err());
    let (_dir, base) = common::file("sizes");
    let mapped = sqlite::Bytes::fixed::<{ i64::MAX as u64 }>();
    for (cache, mapped, name) in [
        (sqlite::Bytes::fixed::<1>(), None, "cache_size"),
        (sqlite::Bytes::fixed::<{ 1 << 42 }>(), None, "cache_size"),
        (sqlite::Bytes::fixed::<4096>(), Some(mapped), "mmap_size"),
    ] {
        let mut config = base.clone();
        config.options.cache_size = cache;
        config.options.mmap_size = mapped.unwrap_or(config.options.mmap_size);
        let end = config.stage::<Item>().map(drop);
        assert!(
            matches!(end, Err(sqlite::Error::Setting(told)) if told.starts_with(name)),
            "{end:?}"
        );
    }
}
