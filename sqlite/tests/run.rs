//! what a statement answers, and how much it may take

use crate::common::shop;
use dope_test::alloc;
use sqlite::value;
use std::{io, time};

pub mod common;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

struct Answers;

#[dope_fiber::service]
impl Answers {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use crate::common::shop::Item;
        use dope_fiber::{Op, several::Join};
        let none = shop::Number::one(0).run(db).await;
        assert!(matches!(none, Err(sqlite::Error::Missing)), "{none:?}");
        assert_eq!(shop::Number::first(0).run(db).await?, None);
        assert_eq!(shop::Number::one(1).run(db).await?, 1);
        assert_eq!(shop::Number::first(1).run(db).await?, Some(1));
        for two in [
            shop::Number::one(2).run(db).await,
            shop::Number::first(2).run(db).await.map(|_| 0),
        ] {
            assert!(matches!(two, Err(sqlite::Error::Many)), "{two:?}");
        }
        // a write tells its rows, and not those of the one before it
        assert_eq!(Item::both(7, 8).run(db).await?, 2);
        assert_eq!(Item::make().run(db).await?, 0);
        Item::clear().run(db).await?;
        let none = Item::clear().run(db).await;
        assert!(matches!(none, Err(sqlite::Error::Missing)), "{none:?}");
        // a stream has the connection until its end, and its fault is its end
        let mut torn = shop::Number::torn().run(db);
        assert_eq!(torn.next().await?, Some("whole"));
        assert!(shop::Number::one(1).run(db).now_or_never().await.is_none());
        let end = torn.next().await.map(drop);
        assert!(
            matches!(end, Err(sqlite::Error::Value(value::Cause::Text(0)))),
            "{end:?}"
        );
        assert_eq!(torn.next().await?, None);
        assert!(matches!(torn.next().await, Err(sqlite::Error::Closed)));
        // in a transaction one waits for the other, and a read that is given up changes nothing
        let mut tx = db.begin().await?;
        for _ in 0..2 {
            let mut flow = shop::Number::flow(9).run(&mut tx);
            assert_eq!(flow.next().await?, Some(1));
            drop(flow);
            let mut rows = shop::Number::each(9).run(&tx).await?;
            assert_eq!(rows.next().transpose()?, Some(1));
        }
        let two = (
            shop::Number::sum(100_000).run(&tx),
            shop::Number::upto(3).run(&tx),
        );
        let (sum, upto) = two.join().await;
        assert_eq!((sum?, upto?), (5_000_050_000, vec![1, 2, 3]));
        let slow = shop::Number::sum(100_000).run(&tx);
        assert!(slow.now_or_never().await.is_none());
        Item::put(9).run(&tx).await?;
        tx.commit().await
    }
}

#[test]
fn answers() -> Result<(), dope_fiber::Exit> {
    let (_dir, mut config) = common::file("answers");
    config.limits.hold = time::Duration::from_secs(10);
    config.run(Answers)
}

struct Limits(sqlite::Limits);

#[dope_fiber::service]
impl Limits {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        if self.0.hold.is_zero() {
            // 2,000 steps are two readings of the clock, and 1,500 are one: a pause of the machine is no fault
            for n in [100_000, 138] {
                let end = shop::Number::sum(n).run(db).await;
                assert!(matches!(end, Err(sqlite::Error::Held)), "{end:?}");
            }
            assert_eq!(shop::Number::sum(100).run(db).await?, 5_050);
            return Ok(());
        }
        match shop::Number::texts(257).run(db).await {
            Err(sqlite::Error::Rows) => assert_eq!(self.0.rows, 256),
            Err(sqlite::Error::Value(value::Cause::Bytes(2))) => assert_eq!(self.0.bytes, 513),
            end => assert_eq!((end?.len(), self.0.bytes), (257, 514)),
        }
        // rows that are lent one by one are counted too, those of a stream are not
        let most = i64::from(self.0.rows);
        let mut each = shop::Number::each(most + 1).run(db).await?;
        for n in 1..=most {
            assert_eq!(each.next().transpose()?, Some(n));
        }
        assert!(matches!(each.next(), Some(Err(sqlite::Error::Rows))));
        assert!(each.next().is_none());
        drop(each);
        let mut flow = shop::Number::flow(most + 1).run(db);
        for n in 1..=most + 1 {
            assert_eq!(flow.next().await?, Some(n));
        }
        Ok(())
    }
}

#[test]
fn limits() -> Result<(), dope_fiber::Exit> {
    for (rows, bytes, ms) in [(256, 512, 100), (257, 513, 100), (257, 514, 100), (1, 1, 0)] {
        let (_dir, mut config) = common::file("limits");
        config.limits = sqlite::Limits {
            rows,
            bytes,
            hold: time::Duration::from_millis(ms),
            ..config.limits
        };
        config.run(Limits(config.limits))?;
    }
    Ok(())
}

struct Walk;

impl dope_fiber::Service for Walk {
    type Input = sqlite::Database<shop::All>;
    type Output = Result<(), sqlite::Error>;

    async fn serve(&mut self, db: Self::Input, frame: &mut dope_fiber::Frame) -> Self::Output {
        use dope_fiber::Await;
        use dope_test::alloc::Span;
        use o3::data::bytes::write::Records;
        use sqlite::Rows;
        assert_eq!(shop::Number::one(1).run(db).wait(frame).await?, 1);
        let span = Span::begin();
        let mut rows = shop::Number::each(1_000).run(db).wait(frame).await?;
        assert_eq!(rows.next().transpose()?, Some(1));
        let mut walk = rows.walk();
        for n in 2..=1_000 {
            let row = <Rows<i64> as Records>::next(&mut walk);
            assert_eq!(row.transpose()?, Some(n));
        }
        assert!(<Rows<i64> as Records>::next(&mut walk).is_none());
        span.zero();
        assert!(rows.next().is_none());
        let again = <Rows<i64> as Records>::next(&mut rows.walk()).map(|end| end.map(drop));
        assert!(matches!(again, Some(Err(sqlite::Error::Closed))));
        Ok(())
    }
}

struct Wrong;

#[dope_fiber::service]
impl Wrong {
    async fn serve(&mut self, _db: sqlite::Database<shop::All>) -> io::Result<()> {
        use std::io::Error;
        Err(Error::other("no such shop"))
    }
}

/// a start that failed and a program that failed end a `main` alike, each in its own words
#[test]
fn exit() {
    use sqlite::Config;
    let (dir, config) = common::file("exit");
    let end = config.run(Wrong);
    assert_eq!(format!("{:?}", end.err()), "Some(no such shop)");
    let nowhere = Config::from(dir.join("none/exit.db"));
    let end = format!("{:?}", nowhere.run(Wrong).err());
    assert!(end.contains("unable to open database file"), "{end}");
}

/// a walk through lent rows takes no memory
#[test]
fn walk() -> Result<(), dope_fiber::Exit> {
    let (_dir, config) = common::file("walk");
    config.run(Walk)
}

#[derive(sqlite::Table)]
#[table("keys")]
pub struct Key {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE keys(id INTEGER NOT NULL)",
    "CREATE UNIQUE INDEX one ON keys(id)",
    "INSERT INTO keys VALUES(1)",
    "CREATE TABLE pairs(a INTEGER NOT NULL, b INTEGER NOT NULL)",
    "INSERT INTO pairs VALUES(1, 2)",
])])]
impl Key {
    fn star() -> Vec<i64> {
        "SELECT * FROM keys"
    }

    fn pairs() -> Vec<(i64, i64)> {
        "SELECT * FROM pairs"
    }

    fn find(id: i64) -> Option<i64> {
        "SELECT id FROM keys WHERE id = $1"
    }

    fn put(id: i64) {
        "INSERT INTO keys(id) VALUES($1)"
    }

    fn loose() {
        "DROP INDEX one"
    }

    fn wider() {
        "ALTER TABLE keys ADD COLUMN more"
    }

    fn narrower() {
        "ALTER TABLE pairs DROP COLUMN b"
    }
}

struct Changed;

#[dope_fiber::service]
impl Changed {
    async fn serve(&mut self, db: sqlite::Database<Key>) -> Result<(), sqlite::Error> {
        assert_eq!(Key::find(1).run(db).await?, Some(1));
        Key::loose().run(db).await?;
        Key::put(1).run(db).await?;
        for _ in 0..2 {
            let end = Key::find(1).run(db).await;
            assert!(matches!(end, Err(sqlite::Error::Many)), "{end:?}");
        }
        assert_eq!(Key::star().run(db).await?, [1, 1]);
        assert_eq!(Key::pairs().run(db).await?, [(1, 2)]);
        Key::wider().run(db).await?;
        Key::narrower().run(db).await?;
        let end = Key::star().run(db).await.map(drop);
        assert!(
            matches!(end, Err(sqlite::Error::Value(value::Cause::Left))),
            "{end:?}"
        );
        let end = Key::pairs().run(db).await.map(drop);
        assert!(
            matches!(end, Err(sqlite::Error::Value(value::Cause::Short))),
            "{end:?}"
        );
        Ok(())
    }
}

/// what the opening has found is looked at again when the schema has changed
#[test]
fn changed() -> Result<(), dope_fiber::Exit> {
    let (_dir, config) = common::file("changed");
    config.run(Changed)
}
