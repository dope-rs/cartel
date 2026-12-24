use std::{path, ptr};

pub mod common;

/// another program at the same file
struct File(*mut libsqlite3_sys::sqlite3);

impl File {
    fn open(name: &path::Path) -> Self {
        use std::ffi::CString;
        let name = CString::new(name.as_os_str().as_encoded_bytes()).expect("a name");
        let mut db = ptr::null_mut();
        // SAFETY: the name and the place of the handle live through the call
        let code = unsafe {
            use libsqlite3_sys::sqlite3_open;
            sqlite3_open(name.as_ptr(), &mut db)
        };
        assert_eq!(code, 0);
        Self(db)
    }

    fn run(&self, sql: &std::ffi::CStr) {
        // SAFETY: a connection of its own, open until this value goes
        let code = unsafe {
            use libsqlite3_sys::sqlite3_exec;
            sqlite3_exec(self.0, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        };
        assert_eq!(code, 0, "{sql:?}");
    }
}

impl Drop for File {
    fn drop(&mut self) {
        // SAFETY: the last use of an open connection
        unsafe {
            use libsqlite3_sys::sqlite3_close;
            sqlite3_close(self.0);
        }
    }
}

fn made(tag: &str, sql: &std::ffi::CStr) -> (dope_test::Dir, sqlite::Config) {
    use crate::common::file;
    let (dir, config) = file(tag);
    File::open(&config.path).run(sql);
    (dir, config)
}

#[derive(sqlite::Table)]
#[table("t")]
pub struct Item {
    id: i64,
}

#[sqlite::queries]
impl Item {
    fn both(id: i64) -> u64 {
        "INSERT INTO t VALUES($1),($1)"
    }

    fn put(id: i64) -> u64 {
        "INSERT INTO t VALUES($1)"
    }

    fn all() -> Vec<i64> {
        "SELECT id FROM t ORDER BY id"
    }
}

#[derive(sqlite::Table)]
#[table("u")]
pub struct More {
    id: i64,
}

#[sqlite::queries]
impl More {
    fn index() {
        "CREATE UNIQUE INDEX one ON u(id)"
    }
}

#[sqlite::catalog(Item, More)]
struct Both;

struct Torn(bool);

#[dope_fiber::service]
impl Torn {
    async fn serve(&mut self, db: sqlite::Database<Both>) -> Result<(), sqlite::Error> {
        use std::error::Error as _;
        let is_fail = self.0;
        assert_eq!(Item::put(5).run(db).await?, 1);
        let end = More::index().run(db).await;
        assert!(
            matches!(&end, Err(e) if e.is_unique_violation()),
            "nothing of an index is there: {end:?}"
        );
        let mut left = vec![5];
        let end = Item::both(1).run(db).await;
        if is_fail {
            let Err(error @ sqlite::Error::Partial(1, _)) = end else {
                panic!("one of two is there: {end:?}");
            };
            assert!(error.source().is_none(), "{error}");
            left.insert(0, 1);
        } else {
            assert!(matches!(&end, Err(e) if e.is_unique_violation()), "{end:?}");
        }
        assert_eq!(Item::all().run(db).await?, left);
        let mut tx = db.begin().immediate().await?;
        Item::put(6).run(&tx).await?;
        let point = tx.savepoint().await?;
        Item::put(7).run(&point).await?;
        let end = Item::both(3).run(&point).await;
        assert!(matches!(&end, Err(e) if e.is_unique_violation()), "{end:?}");
        for end in [
            Item::put(8).run(&point).await,
            point.release().await.map(|()| 0),
            Item::put(9).run(&tx).await,
            tx.commit().await.map(|()| 0),
        ] {
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        }
        assert_eq!(
            Item::all().run(db).await?,
            left,
            "nothing of the transaction"
        );
        Ok(())
    }
}

#[test]
fn torn() -> Result<(), sqlite::Error> {
    for (is_fail, table) in [
        (
            true,
            c"CREATE TABLE t(id INTEGER NOT NULL UNIQUE ON CONFLICT FAIL)",
        ),
        (
            false,
            c"CREATE TABLE t(id INTEGER NOT NULL UNIQUE ON CONFLICT ROLLBACK)",
        ),
    ] {
        let (_dir, config) = made("torn", table);
        File::open(&config.path).run(c"CREATE TABLE u(id INTEGER); INSERT INTO u VALUES(1),(1)");
        config.run(Torn(is_fail)).expect("worker")?;
    }
    Ok(())
}

const ONE: &std::ffi::CStr = c"CREATE TABLE t(id INTEGER NOT NULL); INSERT INTO t VALUES(1)";

struct Same;

#[dope_fiber::service]
impl Same {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        assert_eq!(Item::all().run(db).await?, [1, 2]);
        Ok(())
    }
}

#[test]
fn same() -> Result<(), sqlite::Error> {
    use std::fs::rename;
    let (dir, config) = made("same", ONE);
    let staged = config.stage::<Item>()?;
    assert_eq!(Item::put(2).run(&staged)?, 1);
    rename(&config.path, dir.join("away.db")).expect("another name");
    staged.run(Same).expect("worker")
}

#[derive(sqlite::Table)]
#[table("t")]
pub struct Star {
    id: i64,
}

#[sqlite::queries]
impl Star {
    fn all() -> Vec<i64> {
        "SELECT * FROM t"
    }

    fn wider() {
        "ALTER TABLE t ADD COLUMN more"
    }
}

struct Width;

#[dope_fiber::service]
impl Width {
    async fn serve(&mut self, db: sqlite::Database<Star>) -> Result<(), sqlite::Error> {
        use sqlite::value::Cause;
        assert_eq!(Star::all().run(db).await?, [1]);
        Star::wider().run(db).await?;
        let end = Star::all().run(db).await;
        assert!(
            matches!(end, Err(sqlite::Error::Value(Cause::Left))),
            "{end:?}"
        );
        Ok(())
    }
}

#[test]
fn width() -> Result<(), sqlite::Error> {
    let (_dir, config) = made("width", ONE);
    config.run(Width).expect("worker")
}

#[test]
fn first() -> Result<(), sqlite::Error> {
    use sqlite::Access;
    use std::{sync::atomic::AtomicBool, thread, time::Duration};
    let (_dir, mut config) = made("first-read", ONE);
    config.options.access = Access::ReadOnly;
    config.limits.busy_timeout = Duration::from_secs(20);
    let is_over = AtomicBool::new(false);
    thread::scope(|scope| {
        use std::{sync::atomic::Ordering, time::Instant};
        scope.spawn(|| {
            let file = File::open(&config.path);
            while !is_over.load(Ordering::Relaxed) {
                file.run(
                    c"PRAGMA busy_timeout=20000; BEGIN EXCLUSIVE; UPDATE t SET id = 1; COMMIT",
                );
            }
        });
        let start = Instant::now();
        let mut end = Ok(());
        while end.is_ok() && start.elapsed() < Duration::from_secs(1) {
            let staged = config.stage::<Item>();
            end = staged.and_then(|staged| Item::all().run(&staged)).map(drop);
        }
        is_over.store(true, Ordering::Relaxed);
        end
    })
}

#[derive(sqlite::Table)]
#[table("t")]
pub struct Key {
    id: i64,
}

#[sqlite::queries]
impl Key {
    fn find(id: i64) -> Option<i64> {
        "SELECT id FROM t WHERE id = $1"
    }

    fn put(id: i64) -> u64 {
        "INSERT INTO t VALUES($1)"
    }

    fn loose() {
        "DROP INDEX one"
    }
}

struct Unique;

#[dope_fiber::service]
impl Unique {
    async fn serve(&mut self, db: sqlite::Database<Key>) -> Result<(), sqlite::Error> {
        assert_eq!(Key::find(1).run(db).await?, Some(1));
        Key::loose().run(db).await?;
        Key::put(1).run(db).await?;
        for _ in 0..2 {
            let end = Key::find(1).run(db).await;
            assert!(matches!(end, Err(sqlite::Error::Many)), "{end:?}");
        }
        Ok(())
    }
}

#[test]
fn unique() -> Result<(), sqlite::Error> {
    let (_dir, config) = made("unique", ONE);
    File::open(&config.path).run(c"CREATE UNIQUE INDEX one ON t(id)");
    config.run(Unique).expect("worker")
}

#[derive(sqlite::Table)]
#[table("doors")]
pub struct Door {
    id: i64,
    state: String,
}

#[sqlite::queries]
impl Door {
    fn open() -> Vec<i64> {
        Self::select(|d| d.id).filter(|d| d.state == "open")
    }

    fn put(id: i64, state: &str) -> u64 {
        "INSERT INTO doors VALUES($1,$2)"
    }
}

#[test]
fn quotes() -> Result<(), sqlite::Error> {
    let (_dir, config) = made(
        "quotes",
        c"CREATE TABLE doors(id INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT \"open\" CHECK(state IN (\"open\",\"shut\")));
          CREATE INDEX part ON doors(id) WHERE state = \"open\";
          INSERT INTO doors(id) VALUES(1)",
    );
    let staged = config.stage::<Door>()?;
    assert_eq!(Door::put(2, "shut").run(&staged)?, 1);
    let end = Door::put(3, "ajar").run(&staged);
    assert!(
        matches!(&end, Err(sqlite::Error::Database(e)) if e.message.starts_with("CHECK")),
        "{end:?}"
    );
    assert_eq!(Door::open().run(&staged)?, [1]);
    staged.commit()
}
