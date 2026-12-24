pub mod common;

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
    use crate::common::file;
    let (dir, config) = file(tag);
    config.stage::<Old>()?.commit()?;
    Ok((dir, config))
}

#[derive(sqlite::Table)]
#[table("users")]
pub struct Look {
    id: i64,
}

#[sqlite::queries]
impl Look {
    fn all() -> (i64, i64, i64) {
        "SELECT user_version, (SELECT count(*) FROM users), (SELECT count(*) FROM orders) FROM pragma_user_version"
    }
}

/// the version of the file, its users and their orders
fn look(config: &sqlite::Config) -> Result<(i64, i64, i64), sqlite::Error> {
    let config = sqlite::Config::from(config.path.clone());
    Look::all().run(&config.stage::<Look>()?)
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

    fn gone(id: i64) -> u64 {
        Self::delete().filter(|u| u.id == id)
    }
}

struct Keys;

#[dope_fiber::service]
impl Keys {
    async fn serve(&mut self, db: sqlite::Database<User>) -> Result<(), sqlite::Error> {
        assert_eq!(User::orders().run(db).await?, 3, "the rows of a child");
        let end = User::order(9).run(db).await;
        assert!(
            matches!(&end, Err(e) if e.is_foreign_key_violation()),
            "{end:?}"
        );
        let tx = db.begin().await?;
        assert_eq!(User::gone(1).run(&tx).await?, 1);
        assert_eq!(User::orders().run(&tx).await?, 1, "a cascade");
        tx.rollback().await
    }
}

#[test]
fn rebuild() -> Result<(), sqlite::Error> {
    let (_dir, config) = old("rebuild")?;
    config.run(Keys).expect("worker")?;
    assert_eq!(look(&config)?, (2, 2, 3));
    config.run(Keys).expect("worker")
}

#[test]
fn both() -> Result<(), sqlite::Error> {
    use crate::common::Side;
    let (_dir, config) = old("both")?;
    Side(config.clone(), Keys).beside(Side(config, Keys))
}

#[derive(sqlite::Table)]
#[table("users")]
pub struct Mail {
    id: i64,
    mail: String,
}

#[sqlite::queries(user_version = 7, migrations = &[
    (0, &["CREATE TABLE users(id TEXT)"]),
    (1, &["ALTER TABLE users ADD COLUMN mail TEXT DEFAULT 'none'"]),
])]
impl Mail {
    fn of(id: i64) -> String {
        "SELECT mail FROM users WHERE id = $1"
    }
}

#[test]
fn upgrade() -> Result<(), sqlite::Error> {
    let (_dir, config) = old("upgrade")?;
    let staged = config.stage::<Mail>()?;
    assert_eq!(Mail::of(2).run(&staged)?, "none");
    staged.commit()?;
    assert_eq!(look(&config)?, (7, 2, 3));
    Ok(())
}

struct Other;

impl sqlite::Catalog for Other {
    const SCHEMA: Option<&'static sqlite::Schema> =
        Some(&sqlite::Schema::new(3, &[(2, &["DROP TABLE orders"])]));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

#[test]
fn unknown() -> Result<(), sqlite::Error> {
    use sqlite::{Bytes, JournalMode};
    use std::fs::read;
    let (_dir, mut config) = old("unknown")?;
    config.options.journal_mode = JournalMode::Wal(Bytes::fixed::<4096>());
    let before = read(&config.path).expect("a file");
    let end = config.stage::<Other>().map(drop);
    assert!(matches!(end, Err(sqlite::Error::Version(1))), "{end:?}");
    let after = read(&config.path).expect("a file");
    assert!(before == after, "a file of another version is changed");
    assert_eq!(look(&config)?, (1, 2, 3));
    Ok(())
}

struct Twice;

impl sqlite::Catalog for Twice {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        2,
        &[(
            1,
            &[
                "INSERT INTO users VALUES(3,'Cy')",
                "INSERT INTO users VALUES(3,'Di')",
            ],
        )],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

#[test]
fn middle() -> Result<(), sqlite::Error> {
    let (_dir, config) = old("middle")?;
    let end = config.stage::<Twice>().map(drop);
    assert!(
        matches!(&end, Err(e) if e.is_unique_violation() && !e.is_foreign_key_violation()),
        "{end:?}"
    );
    assert_eq!(look(&config)?, (1, 2, 3));
    Ok(())
}

struct Wrong;

impl sqlite::Catalog for Wrong {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        2,
        &[(
            1,
            &[
                "DELETE FROM orders",
                "CREATE TABEL more(id INTEGER PRIMARY KEY)",
            ],
        )],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

#[test]
fn wrong() -> Result<(), sqlite::Error> {
    let (_dir, config) = old("wrong")?;
    let end = config.stage::<Wrong>().err();
    assert_eq!(
        end.expect("no SQL").to_string(),
        r#"the program does not fit its database in 1 place
migrations: near "TABEL": syntax error
    CREATE TABEL more(id INTEGER PRIMARY KEY)"#
    );
    assert_eq!(look(&config)?, (1, 2, 3));
    Ok(())
}

struct Bob;

impl sqlite::Catalog for Bob {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        2,
        &[(1, &["DELETE FROM users WHERE id = 2"])],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

struct Ada;

impl sqlite::Catalog for Ada {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        2,
        &[(1, &["DELETE FROM users WHERE id = 1"])],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

struct Idle;

#[dope_fiber::service]
impl Idle {
    async fn serve(&mut self, _db: sqlite::Database<Ada>) {}
}

#[test]
fn orphan() -> Result<(), sqlite::Error> {
    let (_dir, config) = old("orphan")?;
    let one = "the program does not fit its database in 1 place\nmigrations: orders: row 12 has no parent in users";
    let end = config.stage::<Bob>()?.commit().err();
    assert_eq!(end.expect("a row without a parent").to_string(), one);
    let two = "the program does not fit its database in 1 place\nmigrations: orders: row 10 and 1 more have no parent in users";
    let end = config.stage::<Ada>()?.commit().err();
    assert_eq!(end.expect("rows without a parent").to_string(), two);
    let Err(end) = config.run(Idle) else {
        panic!("served with a row without a parent");
    };
    let end = end.to_string();
    assert!(end.contains(two), "{end}");
    assert_eq!(look(&config)?, (1, 2, 3));
    Ok(())
}
