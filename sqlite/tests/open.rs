//! a file is opened with the settings of its program, brought to its version and judged: all of it, or nothing is changed

use std::{sync::mpsc, time};

pub mod common;

/// what the program finds in a file
#[derive(sqlite::Table)]
pub struct Probe {
    id: i64,
}

#[sqlite::queries]
impl Probe {
    fn settings() -> (String, i64, i64, i64, i64) {
        "SELECT * FROM pragma_journal_mode,pragma_foreign_keys,pragma_synchronous,pragma_cache_size,pragma_journal_size_limit"
    }

    fn version() -> i64 {
        "SELECT user_version FROM pragma_user_version"
    }

    fn tables() -> Vec<String> {
        "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name"
    }
}

struct Old;

impl sqlite::Catalog for Old {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        1,
        &[(
            0,
            &[
                "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)",
                "CREATE TABLE orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users ON DELETE CASCADE)",
                "INSERT INTO users VALUES(1,'Ada'),(2,'Bob')",
                "INSERT INTO orders VALUES(10,1),(11,1),(12,2)",
            ],
        )],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

fn old(tag: &str) -> Result<(dope_test::Dir, sqlite::Config), sqlite::Error> {
    let (dir, config) = common::file(tag);
    config.stage::<Old>()?.commit()?;
    Ok((dir, config))
}

#[test]
fn settings() -> Result<(), sqlite::Error> {
    use sqlite::Synchronous;
    use std::time::Instant;
    let (dir, mut config) = common::file("settings");
    let stage = config.stage::<Probe>()?;
    let found = Probe::settings().run(&stage)?;
    assert_eq!(found, ("delete".into(), 1, 3, -8192, 0));
    stage.commit()?;
    config.options.journal_mode = sqlite::JournalMode::Wal(sqlite::Bytes::fixed::<65536>());
    config.options.mmap_size = sqlite::Bytes::fixed::<1048576>();
    config.options.cache_size = sqlite::Bytes::fixed::<4096>();
    for (synchronous, code) in [
        (Synchronous::Off, 0),
        (Synchronous::Full, 2),
        (Synchronous::Normal, 1),
    ] {
        config.options.synchronous = synchronous;
        let found = Probe::settings().run(&config.stage::<Probe>()?)?;
        assert_eq!(found, ("wal".into(), 1, code, -4, 65536));
    }
    // another one waits as long as it may, and the last one leaves no log behind
    let stage = config.stage::<Probe>()?;
    assert!(dir.join("x.db-wal").exists());
    let start = Instant::now();
    config.limits.busy_timeout = time::Duration::from_millis(4);
    let end = config.stage::<Probe>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
    assert!(start.elapsed() >= config.limits.busy_timeout);
    drop(stage);
    assert!(!dir.join("x.db-wal").exists());
    Ok(())
}

#[test]
fn sizes() {
    assert!(sqlite::Bytes::try_from(1 << 63).is_err());
    let (_dir, base) = common::file("sizes");
    for (cache, mapped, name) in [
        (1, 0, "cache_size"),
        (1 << 42, 0, "cache_size"),
        (4096, i64::MAX as u64, "mmap_size"),
    ] {
        let mut config = base.clone();
        config.options.cache_size = cache.try_into().expect("a size");
        config.options.mmap_size = mapped.try_into().expect("a size");
        let end = config.stage::<Probe>().map(drop);
        assert!(
            matches!(end, Err(sqlite::Error::Setting(told)) if told.starts_with(name)),
            "{end:?}"
        );
    }
}

#[test]
fn paths() -> Result<(), sqlite::Error> {
    use std::fs::{metadata, set_permissions, write};
    let (dir, mut config) = old("paths")?;
    for bad in ["", ":memory:", "bad\0path"] {
        use std::path::PathBuf;
        let end = sqlite::Config::from(PathBuf::from(bad)).stage::<Old>();
        assert!(matches!(end.err(), Some(sqlite::Error::Path)), "{bad:?}");
    }
    let mut mode = metadata(&config.path).expect("a file").permissions();
    mode.set_readonly(true);
    set_permissions(&config.path, mode).expect("a file of mine");
    let end = config.stage::<Old>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Readonly)), "{end:?}");
    config.options.access = sqlite::Access::ReadWrite;
    write(dir.join("none.db"), [0xff; 512]).expect("a file");
    for (name, why) in [
        (
            "absent.db",
            "SQLite Open failed (14) with unable to open database file",
        ),
        (
            ".",
            "SQLite Open failed (14) with unable to open database file",
        ),
        (
            "none.db",
            "SQLite Prepare failed (26) with file is not a database",
        ),
    ] {
        config.path = dir.join(name);
        let end = config.stage::<Old>().map(drop);
        assert_eq!(end.err().map(|end| end.to_string()).as_deref(), Some(why));
    }
    Ok(())
}

#[derive(sqlite::Table)]
#[table("users")]
pub struct User {
    id: i64,
}

#[sqlite::queries(user_version = 2, migrations = &[(1, &[
    "CREATE TABLE new_users(id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    "INSERT INTO new_users SELECT id, name FROM users",
    "DROP TABLE users",
    "ALTER TABLE new_users RENAME TO users",
])])]
impl User {
    fn orders() -> i64 {
        "SELECT count(*) FROM orders"
    }

    fn order(user: i64) -> u64 {
        "INSERT INTO orders(user_id) VALUES($1)"
    }
}

/// has the file for itself while another one opens it
struct Alone(mpsc::Sender<()>);

#[dope_fiber::service]
impl Alone {
    async fn serve(&mut self, db: sqlite::Database<User>) -> Result<(), sqlite::Error> {
        use dope_fiber::time::sleep;
        let tx = db.begin().exclusive().await?;
        self.0.send(()).expect("another one");
        sleep(time::Duration::from_millis(20)).await;
        tx.commit().await
    }
}

/// a table that others point to is made anew, by one of two programs that come at once
#[test]
fn both() -> Result<(), sqlite::Error> {
    use std::{sync::mpsc::channel, thread::scope};
    let (_dir, config) = old("both")?;
    // who only reads takes the file as it is, and writes nothing
    let mut reader = config.clone();
    reader.options.access = sqlite::Access::ReadOnly;
    let end = reader.stage::<User>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Version(1))), "{end:?}");
    // who has seen the old version while another one makes the new one finds that once he has the lock
    let first = config.stage::<User>()?;
    scope(|scope| {
        use std::thread::sleep;
        let second = scope.spawn(|| -> Result<(), sqlite::Error> {
            let stage = config.stage::<User>()?;
            assert_eq!(User::orders().run(&stage)?, 3, "the rows of a child");
            let end = User::order(9).run(&stage);
            assert!(end.is_err_and(|end| end.is_foreign_key_violation()));
            Ok(())
        });
        sleep(time::Duration::from_millis(50));
        first.commit()?;
        second.join().expect("a thread")
    })?;
    let (held, is_held) = channel();
    let stage = scope(|scope| {
        scope.spawn(|| config.run(Alone(held)).expect("a worker"));
        is_held.recv().expect("held");
        reader.stage::<User>()
    })?;
    assert_eq!(User::orders().run(&stage)?, 3);
    let end = User::order(1).run(&stage);
    assert!(
        matches!(&end, Err(sqlite::Error::Database(e)) if e.message.contains("readonly")),
        "{end:?}"
    );
    Ok(())
}

/// the way from version 1 to `TO` by this one step
struct Step<const TO: i32, const SQL: usize>;

impl<const TO: i32, const SQL: usize> Step<TO, SQL> {
    const STEPS: &'static [&'static str] = &[
        "CREATE TABLE new(id)",
        [
            "ALTER TABLE users ADD COLUMN mail TEXT",
            "INSERT INTO users VALUES(3,'Cy'),(3,'Di')",
            "CREATE TABEL more(id INTEGER PRIMARY KEY)",
            "DELETE FROM users WHERE id = 2",
            "DELETE FROM users WHERE id = 1",
        ][SQL],
    ];
    const ALL: &'static [(i32, &'static [&'static str])] =
        &[(0, &["CREATE TABLE users(id TEXT)"]), (1, Self::STEPS)];
}

impl<const TO: i32, const SQL: usize> sqlite::Catalog for Step<TO, SQL> {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(TO, Self::ALL));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

struct Far;

impl sqlite::Catalog for Far {
    const SCHEMA: Option<&'static sqlite::Schema> =
        Some(&sqlite::Schema::new(3, &[(2, &["DROP TABLE orders"])]));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

#[derive(sqlite::Table)]
#[table("users")]
pub struct Unfit {
    id: i64,
}

#[sqlite::queries(user_version = 2, migrations = &[(1, &["CREATE TABLE new(id)"])])]
impl Unfit {
    fn bad() -> i64 {
        "SELECT missing FROM users"
    }
}

/// what its opening came to, and what is found in the file behind it
fn moved<S: sqlite::Catalog>() -> Result<(String, i64, bool), sqlite::Error> {
    use sqlite::Staged;
    use std::fs::read;
    let (_dir, mut config) = old("moved")?;
    let before = read(&config.path).expect("a file");
    config.options.journal_mode = sqlite::JournalMode::Wal(sqlite::Bytes::fixed::<4096>());
    let end = config.stage::<S>().and_then(Staged::commit).err();
    let end = end.map(|end| end.to_string()).unwrap_or_default();
    if end.starts_with("no migration") {
        assert!(read(&config.path).expect("a file") == before);
    }
    let stage = sqlite::Config::from(config.path).stage::<Probe>()?;
    let is_new = Probe::tables().run(&stage)?.contains(&"new".into());
    Ok((end, Probe::version().run(&stage)?, is_new))
}

#[test]
fn versions() -> Result<(), sqlite::Error> {
    let refused = |why: &str| format!("the program does not fit its database in 1 place\n{why}");
    assert_eq!(moved::<Step<7, 0>>()?, (String::new(), 7, true));
    for (found, why) in [
        (moved::<Far>()?, "no migration from schema version 1".into()),
        (
            moved::<Step<2, 1>>()?,
            "SQLite Step failed (1555) with UNIQUE constraint failed: users.id".into(),
        ),
        (
            moved::<Step<2, 2>>()?,
            refused(
                "migrations: near \"TABEL\": syntax error\n    CREATE TABEL more(id INTEGER PRIMARY KEY)",
            ),
        ),
        (
            moved::<Step<2, 3>>()?,
            refused("migrations: orders: row 12 has no parent in users"),
        ),
        (
            moved::<Step<2, 4>>()?,
            refused("migrations: orders: row 10 and 1 more have no parent in users"),
        ),
        (
            moved::<Unfit>()?,
            refused("Unfit.bad: no such column: missing\n    SELECT missing FROM users"),
        ),
    ] {
        assert_eq!(found, (why, 1, false));
    }
    Ok(())
}
