//! a file that another program has made, with clauses that our own texts are refused for

use std::{path, ptr};

pub mod common;

/// that program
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

#[derive(sqlite::Table)]
#[table("doors")]
pub struct Door {
    id: i64,
}

#[sqlite::queries]
impl Door {
    fn both(id: i64) -> u64 {
        "INSERT INTO doors(id) VALUES($1),($1)"
    }

    fn put(id: i64, state: &str) -> u64 {
        "INSERT INTO doors VALUES($1,$2)"
    }

    fn ids() -> Vec<i64> {
        "SELECT id FROM doors ORDER BY id"
    }

    fn state(id: i64) -> String {
        "SELECT state FROM doors WHERE id = $1"
    }

    fn index() {
        "CREATE UNIQUE INDEX one ON doors(state)"
    }
}

/// what stays of two rows with one key that are written at once
struct Torn(&'static [i64]);

#[dope_fiber::service]
impl Torn {
    async fn serve(&mut self, db: sqlite::Database<Door>) -> Result<(), sqlite::Error> {
        let end = Door::both(1).run(db).await;
        if let [1, ..] = self.0 {
            assert!(matches!(end, Err(sqlite::Error::Partial(1, _))), "{end:?}");
        } else {
            assert!(matches!(&end, Err(e) if e.is_unique_violation()), "{end:?}");
        }
        assert_eq!(Door::ids().run(db).await?, self.0);
        // a statement that writes no rows has nothing to keep
        let end = Door::index().run(db).await;
        assert!(end.is_err_and(|end| end.is_unique_violation()));
        // in a transaction nothing stays, whatever the table says, and whoever goes on is told
        let mut tx = db.begin().immediate().await?;
        Door::put(6, "shut").run(&tx).await?;
        let point = tx.savepoint().await?;
        let end = Door::both(3).run(&point).await;
        assert!(end.is_err_and(|end| end.is_unique_violation()));
        for end in [
            Door::put(8, "shut").run(&point).await,
            point.release().await.map(|()| 0),
            Door::put(9, "shut").run(&tx).await,
            tx.commit().await.map(|()| 0),
        ] {
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        }
        assert_eq!(Door::ids().run(db).await?, self.0);
        Ok(())
    }
}

#[test]
fn torn() -> Result<(), sqlite::Error> {
    for (table, left) in [
        (
            c"CREATE TABLE doors(id INTEGER NOT NULL UNIQUE ON CONFLICT FAIL, state TEXT); INSERT INTO doors VALUES(4,''),(5,'')",
            &[1, 4, 5][..],
        ),
        (
            c"CREATE TABLE doors(id INTEGER NOT NULL UNIQUE ON CONFLICT ROLLBACK, state TEXT); INSERT INTO doors VALUES(4,''),(5,'')",
            &[4, 5],
        ),
    ] {
        let (_dir, config) = common::file("torn");
        File::open(&config.path).run(table);
        config.run(Torn(left)).expect("a worker")?;
    }
    Ok(())
}

/// names in quotes that are texts stand in its schema, and it can be written and read
#[test]
fn quotes() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("quotes");
    File::open(&config.path).run(
        c"CREATE TABLE doors(id INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT \"open\" CHECK(state IN (\"open\",\"shut\")));
          CREATE INDEX part ON doors(id) WHERE state = \"open\";
          INSERT INTO doors(id) VALUES(1)",
    );
    let stage = config.stage::<Door>()?;
    assert_eq!(Door::put(2, "shut").run(&stage)?, 1);
    let end = Door::put(3, "ajar").run(&stage);
    assert!(
        matches!(&end, Err(sqlite::Error::Database(e)) if e.message.starts_with("CHECK")),
        "{end:?}"
    );
    assert_eq!(Door::state(1).run(&stage)?, "open");
    stage.commit()
}
