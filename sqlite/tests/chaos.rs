use std::time;

pub mod common;

const LONG: time::Duration = time::Duration::from_secs(20);

#[derive(sqlite::Table)]
#[table("entries")]
pub struct Entry {
    pub id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE entries (id INTEGER PRIMARY KEY) STRICT"
])])]
impl Entry {
    fn words(n: i64) -> String {
        "SELECT printf('%.*c', ?1 % 3000 + 1, 'x') || ?1"
    }

    const UPTO: &str = "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM r WHERE i < ?1) SELECT i FROM r";

    fn list(n: i64) -> Vec<i64> {
        Self::UPTO
    }

    fn flow(n: i64) -> Stream<i64> {
        Self::UPTO
    }

    fn wrong() -> i64 {
        "SELECT 'text'"
    }

    fn put(id: i64) {
        Self::insert(|e| e.id = id)
    }

    fn mine(from: i64, to: i64) -> Vec<i64> {
        Self::select(|e| e.id)
            .filter(|e| e.id >= from && e.id < to)
            .order_by(|e| e.id)
    }
}

#[dope_fiber::fiber]
async fn nest(
    db: sqlite::Database<Entry>,
    book: &dope_test::Book,
    way: usize,
) -> Result<(), sqlite::Error> {
    let (one, two, three) = (
        book.id(dope_test::Fate::Gone),
        book.id(dope_test::Fate::Gone),
        book.id(dope_test::Fate::Gone),
    );
    let mut tx = db.begin().immediate().timeout(LONG).await?;
    Entry::put(one).run(&tx).timeout(LONG).await?;
    let mut kept = dope_test::Fate::Gone;
    {
        let mut point = tx.savepoint().timeout(LONG).await?;
        Entry::put(two).run(&point).timeout(LONG).await?;
        match way % 3 {
            0 => {}
            1 => {
                point.rollback().timeout(LONG).await?;
                Entry::put(three).run(&point).timeout(LONG).await?;
            }
            _ => {
                point.release().timeout(LONG).await?;
                kept = dope_test::Fate::There;
            }
        }
    }
    match way / 3 {
        0 => return Ok(()),
        1 => return tx.rollback().timeout(LONG).await,
        _ => tx.commit().timeout(LONG).await?,
    }
    book.write(one, dope_test::Fate::There);
    book.write(two, kept);
    Ok(())
}

#[dope_fiber::fiber]
async fn actor(
    db: sqlite::Database<Entry>,
    seed: u64,
    end: time::Instant,
    book: &dope_test::Book,
) -> Result<(), sqlite::Error> {
    use dope_test::Dice;
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    while time::Instant::now() < end {
        let n = dice.roll(1_000_000) as i64;
        let short = time::Duration::from_millis(dice.roll(4) as u64);
        match dice.roll(100) {
            0..35 => {
                let got = Entry::words(n).run(db).timeout(LONG).await?;
                let size = (n % 3000) as usize + 1 + n.to_string().len();
                assert!(got.len() == size && got.ends_with(&n.to_string()));
            }
            35..50 => {
                let got = Entry::list(n % 700 + 1).run(db).timeout(LONG).await?;
                assert!(got.into_iter().eq(1..=n % 700 + 1));
            }
            50..60 => {
                let id = book.id(dope_test::Fate::Either);
                Entry::put(id).run(db).timeout(LONG).await?;
                book.write(id, dope_test::Fate::There);
                let again = Entry::put(id).run(db).timeout(LONG).await;
                assert!(again.is_err_and(|error| error.is_unique_violation()));
            }
            60..70 => {
                let id = book.id(dope_test::Fate::Either);
                match Entry::put(id).run(db).timeout(short).await {
                    Ok(()) => book.write(id, dope_test::Fate::There),
                    Err(sqlite::Error::Elapsed(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            70..85 => nest(db, book, dice.roll(9)).await?,
            85..95 => {
                let upto = n % 50;
                let mut flow = Entry::flow(5_000).run(db);
                for n in 1..=upto {
                    assert_eq!(flow.next().timeout(LONG).await?, Some(n));
                }
            }
            _ => {
                let got = Entry::wrong().run(db).timeout(LONG).await;
                assert!(matches!(got, Err(sqlite::Error::Value(_))), "{got:?}");
            }
        }
    }
    Ok(())
}

struct Chaos(u64);

#[dope_fiber::service]
impl Chaos {
    async fn serve(&mut self, db: sqlite::Database<Entry>) -> Result<(), sqlite::Error> {
        let from = self.0 as i64 * 1_000_000_000;
        let book = dope_test::Book::new(from);
        let end = time::Instant::now() + time::Duration::from_secs(3);
        let actors = [1, 2, 3, 4, 5, 6, 7, 8].map(|i| actor(db, self.0 * 100 + i, end, &book));
        actors.try_join().await?.for_each(drop);
        for id in Entry::mine(from, from + 1_000_000_000).run(db).await? {
            assert_eq!(book.found(id), Ok(()), "{id}");
        }
        assert_eq!(book.lost(), None, "confirmed and not there");
        Ok(())
    }
}

#[test]
fn chaos() -> Result<(), sqlite::Error> {
    use crate::common::{Side, file};
    let (_dir, mut config) = file("chaos");
    config.limits.busy_timeout = time::Duration::from_secs(60);
    config.limits.hold = time::Duration::from_secs(10);
    Side(config.clone(), Chaos(1)).beside(Side(config, Chaos(2)))
}
