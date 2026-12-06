cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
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
        pub(crate) fn by_id(id: i64) -> Self {
            Self::filter(|user| user.id == id).one()
        }

        pub(crate) fn peer_ids(min_age: i32, min_peer_id: i64, pattern: &str) -> Vec<(i64, i64)> {
            Self::join::<UserQuery>(|left, right| {
                left.id < right.id && left.active == right.active
            })
            .filter(|pair| {
                pair.1.id >= min_peer_id && (pair.0.age >= min_age || pair.1.age >= min_age)
                    && pair.0.nickname.is_not_null() && pair.0.name.glob(pattern)
            })
            .select(|pair| (pair.0.id, pair.1.id))
            .all()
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
