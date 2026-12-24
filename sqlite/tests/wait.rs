use dope::timer;
use std::{array, pin, process, task, time};

pub mod common;

#[derive(sqlite::Table)]
#[table("items")]
pub struct Item {
    id: i64,
    value: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER NOT NULL)",
    "INSERT INTO items VALUES(1, 0)"
])])]
impl Item {
    fn add(id: i64) {
        "INSERT INTO items VALUES($1, 0)"
    }

    fn count() -> i64 {
        "SELECT count(*) FROM items"
    }

    fn bump() -> i64 {
        Self::update(|r| r.value = r.value + 1)
            .filter(|r| r.id == 1)
            .returning(|r| r.value)
    }

    fn value() -> i64 {
        Self::select(|r| r.value).filter(|r| r.id == 1)
    }

    fn values() -> Stream<i64> {
        Self::select(|r| r.value)
    }

    /// two rows, each of them more than a turn
    fn slow() -> Vec<i64> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM r WHERE i < 100000)
         SELECT sum(i) FROM r UNION ALL SELECT sum(i) FROM r"
    }
}

struct Line;

#[dope_fiber::service]
impl Line {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        use dope_fiber::{Op, several::Join, time::sleep};
        let tx = db.begin().await?;
        let hold = block! {
            sleep(time::Duration::from_millis(20)).await;
            tx.commit().await?;
            Item::bump().run(db).await
        };
        let mut values = Item::values().run(db);
        let (late, gone, a, cut, b) = (
            hold,
            db.begin()
                .immediate()
                .timeout(time::Duration::from_millis(1)),
            Item::bump().run(db),
            values.next().timeout(time::Duration::from_millis(2)),
            Item::bump().run(db),
        )
            .join()
            .await;
        assert!(matches!(gone, Err(sqlite::Error::Elapsed(_))));
        assert!(matches!(cut, Err(sqlite::Error::Elapsed(_))));
        assert_eq!((a?, b?, late?), (1, 2, 3));
        assert_eq!(values.next().await?, Some(3));
        Ok(())
    }
}

#[test]
fn line() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("line");
    config.run(Line).expect("worker")
}

fn pair<S>(config: &sqlite::Config, service: S) -> impl process::Termination + use<S>
where
    S: dope_fiber::Service<
            Input = (sqlite::Database<Item>, sqlite::Database<Item>),
            Output = Result<(), sqlite::Error>,
        >,
{
    use dope::native::Engine;
    use dope_manifold::log::Stderr;
    service.run::<Engine, Stderr, 0>((config, config))
}

struct Blocked;

#[dope_fiber::service]
impl Blocked {
    async fn serve(
        &mut self,
        a: sqlite::Database<Item>,
        b: sqlite::Database<Item>,
    ) -> Result<(), sqlite::Error> {
        use dope_fiber::{Op, several::Join};
        let reader = a.begin().await?;
        assert_eq!(Item::value().run(&reader).await?, 0);
        let (write, ()) = (Item::bump().run(b), block! { drop(reader) }).join().await;
        assert_eq!(write?, 1);
        let read = Item::value().run(b).now_or_never().await;
        assert_eq!(read.expect("released")?, 1);
        Ok(())
    }
}

#[test]
fn blocked() -> impl process::Termination {
    let (_dir, config) = common::file("blocked");
    pair(&config, Blocked)
}

struct Write;

#[dope_fiber::service]
impl Write {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        for _ in 0..50 {
            Item::bump().run(db).await?;
        }
        Ok(())
    }
}

#[test]
fn writers() -> Result<(), sqlite::Error> {
    use crate::common::Side;
    let (_dir, mut config) = common::file("writers");
    config.limits.busy_timeout = time::Duration::from_secs(60);
    Side(config.clone(), Write).beside(Side(config.clone(), Write))?;
    assert_eq!(Item::value().run(&config.stage::<Item>()?)?, 100);
    Ok(())
}

struct Retry {
    begin: sqlite::Begin<Item, sqlite::Exclusive>,
    pauses: array::IntoIter<u64, 7>,
    last: Option<(timer::Tick, u64)>,
}

impl dope_fiber::Op for Retry {
    type Output = Result<sqlite::Transaction<Item>, sqlite::Error>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let now = turn.now();
        if let Some((last, ms)) = self.last.take() {
            use dope::timer::Span;
            assert!(now.since(last) >= Span::ms(ms), "{ms}");
        }
        let result = pin::Pin::new(&mut self.begin).poll(turn);
        if result.is_pending() {
            self.last = self.pauses.next().map(|ms| (now, ms));
        } else {
            assert_eq!(self.pauses.len(), 0);
        }
        result
    }
}

struct Busy;

#[dope_fiber::service]
impl Busy {
    async fn serve(
        &mut self,
        a: sqlite::Database<Item>,
        b: sqlite::Database<Item>,
    ) -> Result<(), sqlite::Error> {
        use dope_fiber::{Op, several::Join, time::Elapsed};
        use std::error::Error as _;
        let tx = a.begin().immediate().await?;
        let start = time::Instant::now();
        let begin = Retry {
            begin: b.begin().exclusive(),
            pauses: [1, 2, 4, 8, 16, 32, 50].into_iter(),
            last: None,
        };
        assert!(matches!(begin.await, Err(sqlite::Error::Busy)));
        assert!(start.elapsed() >= time::Duration::from_millis(200));
        let late = Elapsed { sent: false };
        for error in [sqlite::Error::Busy, late.into()] {
            use dope::Away;
            assert!(error.source().is_some_and(|e| e.is::<Away>()));
        }
        assert!(sqlite::Error::Held.source().is_none());
        assert!(Item::add(3).run(b).now_or_never().await.is_none());
        assert_eq!(Item::count().run(b).await?, 1);
        let reader = b.begin().await?;
        assert_eq!(Item::count().run(&reader).await?, 1);
        assert!(matches!(
            Item::add(4).run(&reader).await,
            Err(sqlite::Error::Busy)
        ));
        Item::add(2).run(&tx).await?;
        let release = block! {
            assert!(a.begin().now_or_never().await.is_none());
            drop(reader);
            Item::add(3).run(b).await
        };
        let (commit, add) = (tx.commit(), release).join().await;
        commit?;
        add?;
        assert_eq!(Item::count().run(a).await?, 3);
        let reader = b.begin().await?;
        assert_eq!(Item::count().run(&reader).await?, 3);
        let writer = a.begin().immediate().await?;
        Item::add(4).run(&writer).await?;
        assert!(matches!(writer.commit().await, Err(sqlite::Error::Busy)));
        drop(reader);
        assert_eq!(Item::count().run(a).await?, 3);
        Ok(())
    }
}

#[test]
fn busy() -> impl process::Termination {
    let (_dir, mut config) = common::file("busy");
    config.limits.busy_timeout = time::Duration::from_millis(200);
    pair(&config, Busy)
}

struct First;

#[dope_fiber::service]
impl First {
    async fn serve(
        &mut self,
        a: sqlite::Database<Item>,
        b: sqlite::Database<Item>,
    ) -> Result<(), sqlite::Error> {
        use dope_fiber::several::Join;
        let holder = a.begin().immediate().await?;
        Item::add(2).run(&holder).await?;
        let mut tx = b.begin().await?;
        let start = time::Instant::now();
        assert!(matches!(
            Item::add(3).run(&tx).await,
            Err(sqlite::Error::Busy)
        ));
        assert!(start.elapsed() >= time::Duration::from_millis(200));
        let point = tx.savepoint().await?;
        let (commit, add) = (holder.commit(), Item::add(3).run(&point)).join().await;
        commit?;
        add?;
        point.release().await?;
        tx.commit().await?;
        assert_eq!(Item::count().run(a).await?, 3);
        Ok(())
    }
}

#[test]
fn first() -> impl process::Termination {
    let (_dir, mut config) = common::file("first-write");
    config.limits.busy_timeout = time::Duration::from_millis(200);
    pair(&config, First)
}

struct Late;

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        use dope_fiber::several::Join;
        use std::thread::sleep;
        let tx = db.begin().await?;
        // longer than `busy_timeout`: a wait counts from its own beginning, not from that of the turn
        sleep(time::Duration::from_millis(550));
        let (slow, count) = (Item::slow().run(&tx), Item::count().run(&tx)).join().await;
        assert_eq!((slow?, count?), (vec![5_000_050_000; 2], 1));
        Ok(())
    }
}

#[test]
fn late() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("late-turn");
    config.limits.hold = time::Duration::from_secs(10);
    config.limits.busy_timeout = time::Duration::from_millis(500);
    config.run(Late).expect("worker")
}

struct Once<'a, T>(&'a mut T);

impl<T: dope_fiber::Op + Unpin> dope_fiber::Op for Once<'_, T> {
    type Output = bool;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let end = pin::Pin::new(&mut *self.0).poll(turn);
        task::Poll::Ready(end.is_ready())
    }
}

/// what is forgotten with the connection in it
#[derive(Clone, Copy)]
enum Gone {
    Transaction,
    Stream,
    Answer,
    Within,
}

#[dope_fiber::service]
impl Gone {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<(), sqlite::Error> {
        use std::mem::forget;
        let limit = time::Duration::from_secs(5);
        match self {
            Self::Transaction => forget(db.begin().await?),
            Self::Stream => {
                let mut values = Item::values().run(db);
                assert_eq!(values.next().await?, Some(0));
                forget(values);
            }
            Self::Answer => {
                let mut slow = Item::slow().run(db);
                assert!(!Once(&mut slow).await);
                forget(slow);
            }
            Self::Within => {
                let tx = db.begin().await?;
                let mut slow = Item::slow().run(&tx);
                assert!(!Once(&mut slow).await);
                forget(slow);
                let end = Item::count().run(&tx).timeout(limit).await;
                assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
            }
        }
        let start = time::Instant::now();
        for _ in 0..2 {
            let end = Item::count().run(db).timeout(limit).await;
            assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
            let end = db.begin().timeout(limit).await;
            assert!(matches!(end.err(), Some(sqlite::Error::Busy)));
        }
        assert!(start.elapsed() >= time::Duration::from_millis(150));
        Ok(())
    }
}

#[test]
fn gone() -> Result<(), sqlite::Error> {
    for what in [Gone::Transaction, Gone::Stream, Gone::Answer, Gone::Within] {
        let (_dir, mut config) = common::file("gone");
        config.limits.busy_timeout = time::Duration::from_millis(50);
        config.limits.hold = time::Duration::from_secs(10);
        config.run(what).expect("worker")?;
    }
    Ok(())
}
