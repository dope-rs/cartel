pub mod common;

use std::time;

const LONG: time::Duration = time::Duration::from_secs(20);

#[derive(pg::Table)]
#[table("entries")]
pub struct Entry {
    pub id: i64,
}

#[pg::queries]
impl Entry {
    fn echo(n: i64) -> i64 {
        "SELECT $1::int8"
    }

    fn words(n: i64) -> String {
        "SELECT repeat('x', ($1 % 3000)::int4) || $1::text"
    }

    fn list(n: i64) -> Vec<i64> {
        "SELECT generate_series(1, $1)"
    }

    fn put(id: i64) -> u64 {
        Self::insert(|e| e.id = id)
    }

    fn slow() -> i32 {
        "SELECT 1 FROM pg_sleep(0.02)"
    }

    fn hour() -> i32 {
        "SELECT 1 FROM pg_sleep(3600)"
    }

    fn many() -> i64 {
        "SELECT generate_series(1, 200000::int8)"
    }

    fn zero(n: i32) -> i32 {
        "SELECT 1 / $1"
    }

    fn kill() -> Option<bool> {
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'chaos' AND pid <> pg_backend_pid() ORDER BY random() LIMIT 1"
    }

    fn stop() -> Option<bool> {
        "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'chaos' AND pid <> pg_backend_pid() ORDER BY random() LIMIT 1"
    }

    fn flow() -> Stream<i64> {
        "SELECT generate_series(1, 100000::int8)"
    }

    fn ids() -> Stream<i64> {
        Self::select(|e| e.id).order_by(|e| e.id)
    }
}

fn fate<T>(end: &Result<T, pg::Error>) -> dope_test::Fate {
    match end {
        Ok(_) => dope_test::Fate::There,
        Err(error) if error.is_transaction_resolution_unknown() => dope_test::Fate::Either,
        Err(_) => dope_test::Fate::Gone,
    }
}

fn told<T>(what: &str, end: Result<T, pg::Error>) -> Option<T> {
    match end {
        Ok(value) => Some(value),
        Err(pg::Error::Unknown { .. }) if matches!(what, "put" | "pair" | "kill" | "stop") => None,
        Err(pg::Error::Fault(_)) => None,
        Err(pg::Error::Database(report) | pg::Error::Statement { report, .. })
            if matches!(report.code(), "57014" | "25P02") =>
        {
            None
        }
        Err(error) => panic!("{what}: {error}"),
    }
}

#[dope_fiber::fiber]
async fn pair(
    db: pg::Database<Entry>,
    book: &dope_test::Book,
    way: usize,
) -> Result<(), pg::Error> {
    let (one, two) = (
        book.id(dope_test::Fate::Gone),
        book.id(dope_test::Fate::Gone),
    );
    let tx = db.begin().timeout(LONG).await?;
    Entry::put(one).run(&tx).into_owned().timeout(LONG).await?;
    if way == 0 {
        return Ok(());
    }
    Entry::put(two).run(&tx).into_owned().timeout(LONG).await?;
    if way == 1 {
        return tx.rollback().timeout(LONG).await;
    }
    let end = tx.commit().timeout(LONG).await;
    book.write(one, fate(&end));
    book.write(two, fate(&end));
    match end {
        Err(pg::Error::Aborted) => Ok(()),
        end => end,
    }
}

#[dope_fiber::fiber]
async fn actor(db: pg::Database<Entry>, seed: u64, end: time::Instant, book: &dope_test::Book) {
    use dope_test::Dice;
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    while time::Instant::now() < end {
        let n = dice.roll(1_000_000) as i64;
        let short = time::Duration::from_millis(dice.roll(30) as u64);
        match dice.roll(100) {
            0..40 => {
                let got = Entry::echo(n).run(db).into_owned().timeout(LONG).await;
                assert!(told("echo", got).is_none_or(|got| got == n));
            }
            40..55 => {
                let got = Entry::words(n).run(db).into_owned().timeout(LONG).await;
                let size = (n % 3000) as usize + n.to_string().len();
                assert!(
                    told("words", got)
                        .is_none_or(|got| got.len() == size && got.ends_with(&n.to_string()))
                );
            }
            55..65 => {
                let got = Entry::list(n % 700)
                    .run(db)
                    .into_owned()
                    .timeout(LONG)
                    .await;
                assert!(told("list", got).is_none_or(|got| got.into_iter().eq(1..=n % 700)));
            }
            65..72 => {
                let id = book.id(dope_test::Fate::Either);
                let got = Entry::put(id).run(db).into_owned().timeout(LONG).await;
                book.write(id, fate(&got));
                told("put", got);
            }
            72..75 => {
                let id = book.id(dope_test::Fate::Either);
                let got = Entry::put(id).run(db).into_owned().timeout(short).await;
                book.write(id, fate(&got));
            }
            75..83 => {
                told("pair", pair(db, book, dice.roll(4)).await);
            }
            83..88 => {
                let got = Entry::slow().run(db).into_owned().timeout(short).await;
                if !matches!(got, Err(pg::Error::Late(_))) {
                    told("slow", got);
                }
            }
            88 => {
                let got = Entry::hour().run(db).into_owned().timeout(short).await;
                if !matches!(got, Err(pg::Error::Late(_))) {
                    assert_eq!(told("hour", got), None);
                }
            }
            89..91 => {
                let got = Entry::many().run(db).into_owned().timeout(LONG).await;
                if !matches!(got, Err(pg::Error::Many)) {
                    assert_eq!(told("many", got), None);
                }
            }
            91..96 => {
                let got = Entry::zero(0).run(db).into_owned().timeout(LONG).await;
                if !matches!(&got, Err(pg::Error::Database(r)) if r.code() == "22012") {
                    assert_eq!(told("zero", got), None);
                }
            }
            96..98 => {
                told(
                    "kill",
                    Entry::kill().run(db).into_owned().timeout(LONG).await,
                );
            }
            _ => {
                told(
                    "stop",
                    Entry::stop().run(db).into_owned().timeout(LONG).await,
                );
            }
        }
    }
}

struct Chaos(u64);

#[dope_fiber::service]
impl Chaos {
    async fn serve(&mut self, db: pg::Database<Entry>) -> Result<(), pg::Error> {
        use dope_fiber::time::sleep;
        let book = dope_test::Book::default();
        let end = time::Instant::now() + time::Duration::from_secs(3);
        let actors = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
            .map(|i| actor(db, self.0 * 100 + i, end, &book));
        for () in actors.join().await {}
        sleep(time::Duration::from_millis(100)).await;
        while told("echo", Entry::echo(0).run(db).await).is_none() {}
        for upto in [0, 1, 700, 100_000, 3_000, 1] {
            let mut flow = Entry::flow().run(db);
            for n in 1..=upto {
                assert_eq!(flow.next().timeout(LONG).await?, Some(n));
            }
            drop(flow);
            assert_eq!(Entry::echo(upto).run(db).timeout(LONG).await?, upto);
        }
        let mut ids = Entry::ids().run(db);
        while let Some(id) = ids.next().timeout(LONG).await? {
            assert_eq!(book.found(id), Ok(()), "{id}");
        }
        assert_eq!(book.lost(), None, "confirmed and not there");
        Ok(())
    }
}

#[test]
fn chaos() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start("CREATE TABLE entries (id bigint PRIMARY KEY)")?;
    let config = Cluster::at(server.port, "?application_name=chaos");
    for seed in 1..=3 {
        use dope::native::Engine;
        use dope_fiber::Service as _;
        use dope_manifold::log::Stderr;
        server.sql("TRUNCATE entries")?;
        Chaos(seed)
            .run::<Engine, Stderr, 32>(&config)
            .expect("worker")?;
    }
    Ok(())
}
