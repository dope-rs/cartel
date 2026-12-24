pub mod common;

use redis::command;
use std::{cell, time};

const LONG: time::Duration = time::Duration::from_secs(20);
const LIST: &str = "numbers";

#[derive(Default)]
struct Book {
    sure: cell::Cell<i64>,
    open: cell::Cell<i64>,
}

impl Book {
    fn count(cell: &cell::Cell<i64>) {
        cell.set(cell.get() + 1);
    }
}

fn told<T>(what: &str, end: Result<T, redis::Error>) -> Option<T> {
    match end {
        Ok(value) => Some(value),
        Err(redis::Error::Fault(_)) => None,
        Err(redis::Error::Unknown { name, .. })
            if matches!(name.as_str(), "INCR" | "MULTI" | "SET" | "CLIENT KILL") =>
        {
            None
        }
        Err(error) => panic!("{what}: {error}"),
    }
}

#[dope_fiber::fiber]
async fn watch(db: redis::Database, key: &str) -> Result<Option<bool>, redis::Error> {
    let held = db.connection().timeout(LONG).await?;
    held.watch(&[key]).timeout(LONG).await?;
    let had: Option<i64> = held.get(key).timeout(LONG).await?;
    let next = had.unwrap_or(0) + 1;
    use redis::command::set;
    let end = held
        .multi((set(key, next), command::incr(key)))
        .timeout(LONG)
        .await?;
    Ok(end.map(|((), last)| last == next + 1))
}

#[dope_fiber::fiber]
async fn actor(db: redis::Database, seed: u64, end: time::Instant, book: &Book) {
    use dope_test::Dice;
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let own = format!("own:{seed}");
    let mut last = Some(None);
    while time::Instant::now() < end {
        let n = dice.roll(1_000_000) as i64;
        let short = time::Duration::from_millis(dice.roll(4) as u64);
        match dice.roll(100) {
            0..30 => {
                let text = format!("{}{n}", "x".repeat(n as usize % 3000));
                let got = db.raw::<String>("ECHO", [&text]).timeout(LONG).await;
                assert!(told("echo", got).is_none_or(|got| got == text));
            }
            30..45 => {
                let got: Result<Vec<i64>, _> = db.lrange(LIST, 0, n % 900 - 1).timeout(LONG).await;
                let upto = if n % 900 == 0 { 1000 } else { n % 900 };
                assert!(told("list", got).is_none_or(|got| got.into_iter().eq(0..upto)));
            }
            45..55 => {
                let end = db.set(&own, n).timeout(LONG).await;
                if !matches!(end, Err(redis::Error::Fault(_))) {
                    last = told("set", end).map(|()| Some(n));
                }
            }
            55..65 => {
                let got: Option<Option<i64>> = told("get", db.get(&own).timeout(LONG).await);
                if let (Some(got), Some(last)) = (got, last) {
                    assert_eq!(got, last, "the key of {seed}");
                }
            }
            65..73 => {
                let both = db
                    .multi((command::incr("one"), command::incr("two")))
                    .timeout(LONG)
                    .await;
                if let Some((one, two)) = told("multi", both) {
                    assert_eq!(one, two, "both or none");
                }
            }
            73..80 => {
                let end = db.incr("count").timeout(LONG).await;
                if let Err(redis::Error::Unknown { .. }) = end {
                    Book::count(&book.open);
                }
                if told("incr", end).is_some() {
                    Book::count(&book.sure);
                }
            }
            80..88 => {
                let got = db.raw::<String>("ECHO", ["late"]).timeout(short).await;
                if !matches!(got, Err(redis::Error::Late)) {
                    assert!(told("late", got).is_none_or(|got| got == "late"));
                }
            }
            88..93 => {
                let got = db.incr(LIST).timeout(LONG).await;
                if !matches!(&got, Err(redis::Error::Database(r)) if r.code() == "WRONGTYPE") {
                    assert_eq!(told("wrong", got), None);
                }
            }
            93..98 => {
                let end = told("watch", watch(db, "watched").await);
                assert_ne!(end, Some(Some(false)), "a watched key moved unseen");
            }
            _ => {
                let kill = block! {
                    let held = db.connection().timeout(LONG).await?;
                    let words = ["KILL", "TYPE", "normal", "SKIPME", "yes"];
                    held.raw::<u64>("CLIENT", words).timeout(LONG).await
                };
                told("kill", kill.await);
            }
        }
    }
}

struct Chaos(u64);

#[dope_fiber::service]
impl Chaos {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_fiber::time::sleep;
        db.del(&[LIST, "one", "two", "count", "watched"]).await?;
        let numbers: Vec<i64> = (0..1000).collect();
        db.rpush(LIST, &numbers).await?;
        let book = Book::default();
        let end = time::Instant::now() + time::Duration::from_secs(2);
        let actors = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
            .map(|i| actor(db, self.0 * 100 + i, end, &book));
        for () in actors.join().await {}
        sleep(time::Duration::from_millis(100)).await;
        while told("ping", db.ping().await).is_none() {}
        let (one, two): (Option<i64>, Option<i64>) = db.mget(&["one", "two"]).await?;
        assert_eq!(one, two, "both or none");
        let count: Option<i64> = db.get("count").await?;
        let (sure, open) = (book.sure.get(), book.open.get());
        let count = count.unwrap_or(0);
        assert!(
            (sure..=sure + open).contains(&count),
            "{sure} {count} {open}"
        );
        Ok(())
    }
}

#[test]
fn chaos() {
    use crate::common::Server;
    let server = Server::start(&[]).expect("Redis");
    let config = Server::config(server.port);
    for seed in 1..=3 {
        let end = config.run(Chaos(seed));
        end.expect("worker").expect("commands");
    }
}
