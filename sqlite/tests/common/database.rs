use std::{iter, path, ptr};

/// Creates a native UTF-16 fixture before this binary installs Cartel's allocator.
///
/// # Safety
/// SQLite must have no installed Cartel runtime and no concurrent callers.
pub unsafe fn utf16(path: &path::Path) -> Result<(), std::ffi::NulError> {
    use crate::common::catalog::STABLE_COMMANDS;

    // SAFETY: the caller excludes installed allocators and concurrent SQLite callers.
    unsafe {
        initialize(
            path,
            iter::once("PRAGMA encoding='UTF-16le'").chain(STABLE_COMMANDS.iter().copied()),
        )
    }
}

/// Creates a statistics scan that exceeds one native progress interval.
///
/// # Safety
/// SQLite must have no installed Cartel runtime and no concurrent callers.
pub unsafe fn statistics(path: &path::Path) -> Result<(), std::ffi::NulError> {
    use crate::common::catalog::STABLE_COMMANDS;

    let stats = [
        "ANALYZE",
        "WITH RECURSIVE copies(n) AS (
            VALUES(1) UNION ALL SELECT n + 1 FROM copies WHERE n < 1024
        ) INSERT INTO sqlite_stat1 SELECT 'items', NULL, '1' FROM copies",
    ];
    // SAFETY: the caller excludes installed allocators and concurrent SQLite callers.
    unsafe { initialize(path, STABLE_COMMANDS.iter().copied().chain(stats)) }
}

unsafe fn initialize<'sql>(
    path: &path::Path,
    commands: impl Iterator<Item = &'sql str>,
) -> Result<(), std::ffi::NulError> {
    let path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut db = ptr::null_mut();
    assert_eq!(
        unsafe { libsqlite3_sys::sqlite3_open(path.as_ptr(), &mut db) },
        libsqlite3_sys::SQLITE_OK
    );
    for sql in commands {
        let sql = std::ffi::CString::new(sql)?;
        assert_eq!(
            unsafe {
                libsqlite3_sys::sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    None,
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            },
            libsqlite3_sys::SQLITE_OK
        );
    }
    assert_eq!(
        unsafe { libsqlite3_sys::sqlite3_close(db) },
        libsqlite3_sys::SQLITE_OK
    );
    assert_eq!(
        unsafe { libsqlite3_sys::sqlite3_shutdown() },
        libsqlite3_sys::SQLITE_OK
    );
    Ok(())
}

#[cartel_sqlite::database]
mod integration_database {
    #[table("users")]
    pub struct UserQuery {
        pub id: i64,
        pub name: String,
        pub age: i32,
        pub score: f64,
        pub active: bool,
        pub nickname: Option<String>,
        pub avatar: Option<Vec<u8>>,
    }

    impl UserQuery {
        pub fn by_id(id: i64) -> Self {
            Self::filter(|user| user.id.eq(id)).one()
        }
    }
    const SET_FIELDS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: r#"UPDATE "users" AS q0_0 SET "name" = ?2, "age" = ?3, "score" = ?4 WHERE q0_0."id" = ?1"#,
        parameters: 4,
        columns: 0,
    };
    const USER_NAME: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT name FROM users WHERE id = ?1",
        parameters: 1,
        columns: 1,
    };
    const RENAME_USER: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "UPDATE users SET name = ?2 WHERE id = ?1",
        parameters: 2,
        columns: 0,
    };
    const VALUE_CLASSES: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT NULL, '', X'', '한국어 √'",
        parameters: 0,
        columns: 4,
    };
    const NULL_COMPOSITES: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT NULL, NULL, 23, NULL, 'mixed', 47",
        parameters: 0,
        columns: 6,
    };
    const NUMERIC_CLASSES: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT -7, 1.25, 1",
        parameters: 0,
        columns: 3,
    };
    const INVALID_TEXT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT CAST(X'80' AS TEXT)",
        parameters: 0,
        columns: 1,
    };
    const MULTIPLE_ROWS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT 1 UNION ALL SELECT 2",
        parameters: 0,
        columns: 1,
    };
    const MULTIPLE_TEXT_ROWS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT 'first' UNION ALL SELECT 'second'",
        parameters: 0,
        columns: 1,
    };
    const ROWS_OVER_LIMIT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "WITH RECURSIVE n(x) AS (
        VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 1025
    ) SELECT x FROM n",
        parameters: 0,
        columns: 1,
    };
}
pub use integration_database::{Schema as IntegrationDatabase, UserQuery};

pub const COMMANDS: &[&str] = &[
    "CREATE TABLE users (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        age INTEGER NOT NULL,
        score REAL NOT NULL,
        active INTEGER NOT NULL,
        nickname TEXT,
        avatar BLOB
    )",
    "INSERT INTO users (id, name, age, score, active, nickname, avatar) VALUES
        (1, 'alice',   30, 9.5, 1, 'al',    NULL),
        (2, 'bob',     25, 7.0, 1, NULL,    NULL),
        (3, 'carol',   40, 8.2, 0, 'caz',   x'cafe')",
];
