pub mod common;

#[derive(sqlite::Table)]
pub struct Task {
    id: i64,
    titel: String,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE tasks(id INTEGER PRIMARY KEY,title TEXT NOT NULL)"
])])]
impl Task {
    fn find(id: i64) -> Option<Task> {
        Self::select().filter(|t| t.id == id)
    }

    fn names() -> Vec<String> {
        "SELECT title FROM tasks"
    }

    fn pairs() -> Vec<(i64, String)> {
        "SELECT id FROM tasks -- the title too"
    }
}

fn stage<S: sqlite::Catalog>() -> String {
    let (_dir, config) = common::file("stmt");
    config
        .stage::<S>()
        .err()
        .expect("a wrong start")
        .to_string()
}

#[test]
fn all() {
    assert_eq!(
        stage::<Task>(),
        r#"the program does not fit its database in 2 places
Task.find: no such column: q0.titel
    SELECT q0."id",q0."titel" FROM "tasks" AS q0 WHERE q0."id" = ?1
Task.pairs: columns: the answer reads 2, the text gives 1
    SELECT id FROM tasks -- the title too"#
    );
}

#[derive(sqlite::Columns)]
pub struct Home {
    street: String,
    town: Option<String>,
}

#[derive(sqlite::Table)]
#[table("people")]
pub struct Person {
    id: i64,
    name: String,
    nick: Option<String>,
    #[column(prefix = "home_")]
    home: Home,
    #[column("born")]
    birth: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE people(id INTEGER PRIMARY KEY,Name TEXT,nick TEXT,home_street TEXT,home_town TEXT,born INTEGER NOT NULL)"
])])]
impl Person {
    fn all() -> Vec<Person> {
        Self::select().order_by(|p| p.id)
    }

    fn find(id: i64) -> Option<Person> {
        Self::select().filter(|p| p.id == id)
    }

    fn names() -> Vec<String> {
        "SELECT name FROM people WHERE name IS NOT NULL"
    }
}

#[test]
fn model() {
    let _ = |p: Person| (p.name, p.nick, p.home.street, p.home.town, p.birth);
    assert_eq!(
        stage::<Person>(),
        "the program does not fit its database in 2 places
Person: people.name may be NULL: say NOT NULL in the schema or Option in the model
Person: people.home_street may be NULL: say NOT NULL in the schema or Option in the model"
    );
}

#[derive(sqlite::Table)]
#[table("grown")]
pub struct Grown {
    id: i64,
    name: String,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE people(id INTEGER PRIMARY KEY,name TEXT,age INTEGER)",
    "CREATE VIEW grown AS SELECT id,name FROM people WHERE name IS NOT NULL AND age>17"
])])]
impl Grown {
    fn all() -> Vec<Grown> {
        Self::select().order_by(|g| g.id)
    }
}

#[test]
fn view() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("view");
    let staged = config.stage::<Grown>()?;
    assert!(Grown::all().run(&staged)?.is_empty());
    staged.commit()
}

fn refused(sql: &str, gives: bool) -> Option<String> {
    let why = sqlite::Stmt::refusal(sql, gives)?;
    Some(why.text().to_owned())
}

#[test]
fn raw() {
    for (sql, word) in [
        ("BEGIN IMMEDIATE", "db.begin()"),
        ("commit", "tx.commit()"),
        ("ROLLBACK TO p", "tx.rollback()"),
        ("SAVEPOINT p", "tx.savepoint()"),
        ("RELEASE p", "point.release()"),
        ("PRAGMA journal_mode=WAL", "sqlite::Config"),
        ("ATTACH 'x.db' AS x", "sqlite::Database"),
        ("DETACH x", "sqlite::Database"),
        ("VACUUM", "sqlite3 file VACUUM"),
        ("CREATE TEMP TABLE x(y)", "WITH rows AS"),
        ("CREATE TEMPORARY VIEW x AS SELECT 1", "WITH rows AS"),
        ("INSERT OR FAIL INTO t VALUES(1)", "leaves nothing"),
        ("UPDATE or rollback t SET x = 1", "leaves nothing"),
        (
            "WITH x AS (SELECT 1) INSERT OR ROLLBACK INTO t SELECT 1",
            "leaves nothing",
        ),
        (
            "CREATE TABLE t(x UNIQUE ON CONFLICT FAIL)",
            "leaves nothing",
        ),
        (
            "CREATE TABLE t(x PRIMARY KEY ON CONFLICT ROLLBACK)",
            "leaves nothing",
        ),
        (
            "CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(FAIL, 'no'); END",
            "leaves nothing",
        ),
    ] {
        let reason = refused(sql, true).expect(sql);
        assert!(reason.contains(word), "{sql}: {reason}");
    }
    for sql in [
        "SELECT fail, rollback FROM t WHERE x OR fail",
        "INSERT OR IGNORE INTO t VALUES(1)",
        "INSERT OR REPLACE INTO t(fail) VALUES(1)",
        "INSERT INTO t VALUES('OR FAIL') ON CONFLICT DO NOTHING",
        "CREATE TABLE t(x UNIQUE ON CONFLICT IGNORE)",
        "CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT, 'no'); END",
        "CREATE TRIGGER g AFTER INSERT ON t BEGIN UPDATE u SET x = 1; END",
        "SELECT journal_mode FROM pragma_journal_mode",
    ] {
        assert_eq!(refused(sql, true), None, "{sql}");
    }
    for (sql, word) in [
        ("SELECT count(*) FROM t", "i64"),
        (" -- nothing", "word"),
        ("DELETE FROM t\0", "NUL"),
    ] {
        let reason = refused(sql, false).expect(sql);
        assert!(reason.contains(word), "{sql}: {reason}");
    }
    assert_eq!(refused("DELETE FROM t", false), None);
}

#[derive(sqlite::Table)]
#[table("tasks")]
pub struct Quoted {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &["CREATE TABLE tasks(id INTEGER PRIMARY KEY)"])])]
impl Quoted {
    fn all() -> Vec<String> {
        r#"SELECT "naem" FROM tasks"#
    }

    fn some() -> Vec<i64> {
        r#"SELECT id FROM tasks WHERE "sttaus" <> 'x'"#
    }
}

struct Check;

impl sqlite::Catalog for Check {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        1,
        &[(
            0,
            &[r#"CREATE TABLE tasks(id INTEGER PRIMARY KEY CHECK("di" <> 0))"#],
        )],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

#[test]
fn quoted() {
    assert_eq!(
        stage::<Quoted>(),
        r#"the program does not fit its database in 2 places
Quoted.all: no such column: "naem" - should this be a string literal in single-quotes?
    SELECT "naem" FROM tasks
Quoted.some: no such column: "sttaus" - should this be a string literal in single-quotes?
    SELECT id FROM tasks WHERE "sttaus" <> 'x'"#
    );
    assert_eq!(
        stage::<Check>(),
        r#"the program does not fit its database in 1 place
migrations: no such column: "di" - should this be a string literal in single-quotes?
    CREATE TABLE tasks(id INTEGER PRIMARY KEY CHECK("di" <> 0))"#
    );
}
