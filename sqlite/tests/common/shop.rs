/// the table of these tests
#[derive(sqlite::Table)]
#[table("items")]
pub struct Item {
    pub id: i64,
    pub note: Option<String>,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE items(id INTEGER PRIMARY KEY, note TEXT)",
    "CREATE TABLE parts(item REFERENCES items DEFERRABLE INITIALLY DEFERRED)",
    "INSERT INTO items VALUES(1, 'one'),(2, NULL),(3, 'three')",
])])]
impl Item {
    pub fn ids() -> Vec<i64> {
        "SELECT id FROM items ORDER BY id"
    }

    pub fn count() -> i64 {
        "SELECT count(*) FROM items"
    }

    pub fn put(id: i64) {
        "INSERT INTO items(id) VALUES($1)"
    }

    /// the last one goes on by one: who comes first has the lower number
    pub fn next() -> i64 {
        "UPDATE items SET id = id + 1 WHERE note = 'three' RETURNING id"
    }

    pub fn both(one: i64, two: i64) -> u64 {
        "INSERT INTO items(id) VALUES($1),($2)"
    }

    pub fn part(item: i64) {
        "INSERT INTO parts VALUES($1)"
    }

    pub fn make() -> u64 {
        "CREATE TABLE more(id)"
    }

    pub fn clear() {
        "DELETE FROM items"
    }

    /// renames so many of them, and answers each
    pub fn mark(least: i64) -> i64 {
        "UPDATE items SET note = 'seen' WHERE id >= $1 RETURNING id"
    }

    pub fn marks() -> Vec<i64> {
        "UPDATE items SET note = 'seen' RETURNING id"
    }

    pub fn seen() -> Vec<i64> {
        "SELECT id FROM items WHERE note = 'seen' ORDER BY id"
    }

    /// more than a turn, and it stands on many rows
    pub fn flood() -> Vec<i64> {
        "WITH RECURSIVE r(i) AS (VALUES(10) UNION ALL SELECT i + 1 FROM r WHERE i < 200000)
         INSERT INTO items(id) SELECT i FROM r RETURNING id"
    }
}

/// numbers that stand in no table
#[derive(sqlite::Table)]
pub struct Number {
    pub id: i64,
}

#[sqlite::queries]
impl Number {
    const UPTO: &str = "WITH RECURSIVE r(i) AS (SELECT 1 WHERE $1 > 0 UNION ALL SELECT i + 1 FROM r WHERE i < $1) SELECT i FROM r";

    pub fn one(n: i64) -> i64 {
        Self::UPTO
    }

    pub fn first(n: i64) -> Option<i64> {
        Self::UPTO
    }

    pub fn upto(n: i64) -> Vec<i64> {
        Self::UPTO
    }

    pub fn each(n: i64) -> Rows<i64> {
        Self::UPTO
    }

    pub fn flow(n: i64) -> Stream<i64> {
        Self::UPTO
    }

    /// some fifteen steps of SQLite a number
    pub fn sum(n: i64) -> i64 {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM r WHERE i < $1) SELECT sum(i) FROM r"
    }

    pub fn texts(n: i64) -> Vec<String> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM r WHERE i < $1) SELECT 'ab' FROM r"
    }

    pub fn torn() -> Stream<String> {
        "SELECT 'whole' UNION ALL SELECT CAST(x'ff' AS TEXT)"
    }
}

#[sqlite::catalog(Item, Number)]
pub struct All;
