use cartel_sqlite::{Catalog, Entry};

const TEXT_ROWS: Entry = Entry::new("SELECT 'first' UNION ALL SELECT CAST(X'80' AS TEXT)", 0, 1);
pub(super) const NAME_BY_ID: Entry = Entry::new("SELECT name FROM users WHERE id = ?1", 1, 1);

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    #[table("users")]
    #[derive(PartialEq)]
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
        pub(crate) fn by_id(id: i64) -> Option<Self> {
            Self::filter(|user| user.id == id).optional_value()
        }

        pub(crate) fn remove(id: i64) -> Option<Self> {
            Self::filter(|user| user.id == id).delete().returning(|user| user).optional_value()
        }

        pub(crate) fn remove_by_status(active: bool) -> Vec<Self> {
            Self::filter(|user| user.active == active).delete().returning(|user| user).all()
        }

        pub(crate) fn users() -> Vec<Self> {
            Self::select(|user| user).order_by(|user| user.id).all()
        }

        pub(crate) fn contacts() -> cartel_sqlite::Rows<(i64, String, Option<Vec<u8>>)> {
            Self::select(|user| (user.id, user.name, user.avatar)).order_by(|user| user.id).cursor()
        }

        pub(crate) fn set_fields(id: i64, name: &str, age: i32, score: f64) -> Self {
            Self::filter(|u| u.id == id).update(|u| {
                u.name = name;
                u.age = age;
                u.score = score;
            }).returning(|u| u).value()
        }

        #[query(value)]
        pub(crate) fn increment_age(id: i64) -> i32 {
            ("WITH wanted(id) AS (VALUES (?1)) UPDATE users SET age = age + 1 WHERE id IN wanted RETURNING age", (id,))
        }

        pub(crate) fn peer_ids(min_age: i32, min_peer_id: i64, pattern: &str) -> cartel_sqlite::Rows<(i64, i64)> {
            Self::join::<UserQuery>(|left, right| {
                left.id < right.id && left.active == right.active
            })
            .filter(|pair| {
                pair.1.id >= min_peer_id && (pair.0.age >= min_age || pair.1.age >= min_age)
                    && pair.0.nickname.is_not_null() && pair.0.name.glob(pattern)
            })
            .select(|pair| (pair.0.id, pair.1.id))
            .rows()
        }
    }
    const USER_NAME: Entry = NAME_BY_ID;
    const RENAME_USER: Entry = Entry::new("UPDATE users SET name = ?2 WHERE id = ?1", 2, 0);
    const VALUE_CLASSES: Entry = Entry::new("SELECT NULL, '', X'', '한국어 √'", 0, 4);
    const NULL_COMPOSITES: Entry = Entry::new("SELECT NULL, NULL, 23, NULL, 'mixed', 47", 0, 6);
    const NUMERIC_CLASSES: Entry = Entry::new("SELECT -7, 1.25, 1", 0, 3);
    const INVALID_TEXT: Entry = TEXT_ROWS;
    const MULTIPLE_ROWS: Entry = Entry::new("SELECT 1 UNION ALL SELECT 2", 0, 1);
    const MULTIPLE_TEXT_ROWS: Entry = TEXT_ROWS.read_first();
}

pub struct WritableRead;

impl Catalog for WritableRead {
    const STATEMENTS: &[Entry<'_>] = &[UserQueryIncrementAge::ENTRY.read_first()];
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
