use sqlite::value;
use std::time;

pub mod common;

#[derive(sqlite::Table)]
#[table("items")]
pub struct Item {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &["CREATE TABLE items(id INTEGER PRIMARY KEY)"])])]
impl Item {
    fn add() -> u64 {
        "INSERT INTO items VALUES(1),(2),(3)"
    }

    fn make() -> u64 {
        "CREATE TABLE more(id)"
    }

    fn rows() -> Vec<String> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<257) SELECT 'ab' FROM r"
    }

    const SCAN: &str = "SELECT 'first' UNION ALL SELECT CAST(x'ff' AS TEXT)";

    fn scan() -> Stream<String> {
        Self::SCAN
    }

    fn echo(
        n: u64,
        text: &str,
        blob: sqlite::Static<[u8]>,
        opt: Option<i32>,
    ) -> (u8, String, Vec<u8>, Option<i32>) {
        "SELECT $1,$2,$3,$4"
    }

    fn need() {
        "DELETE FROM items"
    }

    fn first() -> Option<String> {
        Self::SCAN
    }

    /// some 15 steps of SQLite a number
    fn sum(n: i64) -> i64 {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<$1) SELECT sum(i) FROM r"
    }

    fn numbers() -> Vec<i64> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<100000) SELECT i FROM r"
    }

    fn twice() -> Vec<i64> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<100000)
         SELECT sum(i) FROM r UNION ALL SELECT sum(i) FROM r"
    }

    fn many() -> String {
        Self::SCAN
    }
}

struct Calls;

#[dope_fiber::service]
impl Calls {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        use dope_fiber::{Op, several::Join};
        assert_eq!(Item::add().run(db).await?, 3);
        assert_eq!(Item::make().run(db).await?, 0);
        Item::need().run(db).await?;
        assert!(matches!(
            Item::need().run(db).await,
            Err(sqlite::Error::Missing)
        ));
        let (rows, next) = (Item::rows().run(db), Item::first().run(db)).join().await;
        assert_eq!(rows?, vec!["ab"; 257]);
        assert!(matches!(next, Err(sqlite::Error::Many)));
        assert!(matches!(
            Item::many().run(db).await,
            Err(sqlite::Error::Many)
        ));
        let mut scan = Item::scan().run(db);
        assert_eq!(scan.next().await?, Some("first"));
        assert!(Item::add().run(db).now_or_never().await.is_none());
        assert!(matches!(
            scan.next().await,
            Err(sqlite::Error::Value(value::Cause::Text(_)))
        ));
        assert_eq!(scan.next().await?, None);
        assert!(matches!(scan.next().await, Err(sqlite::Error::Closed)));
        let mut tx = db.begin().await?;
        let mut early = Item::scan().run(&mut tx);
        assert_eq!(early.next().await?, Some("first"));
        drop(early);
        let both = (Item::sum(100_000).run(&tx), Item::rows().run(&tx));
        let both = both.join().await;
        assert_eq!((both.0?, both.1?.len()), (5_000_050_000, 257));
        assert!(Item::sum(100_000).run(&tx).now_or_never().await.is_none());
        assert!(Item::twice().run(&tx).now_or_never().await.is_none());
        assert_eq!(Item::add().run(&tx).await?, 3);
        tx.rollback().await?;
        for n in [u64::MAX, 256, 255] {
            let text = String::from("ab");
            match Item::echo(n, &text, sqlite::Static(b"xy"), None)
                .run(db)
                .await
            {
                Err(sqlite::Error::Value(value::Cause::Large(n))) => assert_eq!(n, u64::MAX),
                Err(sqlite::Error::Value(value::Cause::Range(n))) => assert_eq!(n, 256),
                Ok(row) => assert_eq!(row, (255, text, b"xy".to_vec(), None)),
                other => panic!("{other:?}"),
            }
        }
        Ok(())
    }
}

#[test]
fn calls() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("calls");
    config.limits.hold = time::Duration::from_secs(10);
    config.run(Calls).expect("worker")
}

struct Bounds(sqlite::Limits);

#[dope_fiber::service]
impl Bounds {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        if self.0.hold.is_zero() {
            // 2,000 steps are two readings of the clock, and 1,500 are one
            for n in [100_000, 138] {
                let end = Item::sum(n).run(db).await;
                assert!(matches!(end, Err(sqlite::Error::Held)), "{end:?}");
            }
            let end = Item::sum(100).run(db).await?;
            assert_eq!(end, 5_050, "stopped for a pause of the machine");
            assert_eq!(Item::add().run(db).await?, 3);
        } else {
            match Item::rows().run(db).await {
                Err(sqlite::Error::Rows) => assert_eq!(self.0.rows, 256),
                Err(sqlite::Error::Value(value::Cause::Bytes(2))) => {
                    assert_eq!(self.0.bytes, 513);
                }
                other => panic!("{other:?}"),
            }
        }
        Ok(())
    }
}

#[test]
fn limits() -> Result<(), sqlite::Error> {
    for (rows, bytes, ms) in [(256, 512, 100), (257, 513, 100), (257, 514, 0)] {
        let (_dir, mut config) = common::file("limits");
        config.limits = sqlite::Limits {
            rows,
            bytes,
            hold: time::Duration::from_millis(ms),
            ..config.limits
        };
        config.run(Bounds(config.limits)).expect("worker")?;
    }
    Ok(())
}

struct Scan;

#[dope_fiber::service]
impl Scan {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        use dope_fiber::several::Join;
        use std::cell::Cell;
        let flag = Cell::new(false);
        let ran = &flag;
        let scan = block! {
            let rows = Item::numbers().run(db).await?;
            assert!(ran.get());
            assert!(rows.into_iter().eq(1..=100_000));
            Ok(())
        };
        let (end, ()) = (scan, block! { ran.set(true) }).join().await;
        end
    }
}

#[test]
fn scan() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("scan");
    config.limits.rows = 100_000;
    config.run(Scan).expect("worker")
}
