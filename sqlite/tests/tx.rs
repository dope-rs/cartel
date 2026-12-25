//! what is written together stays together, or nothing of it does

use crate::common::shop;
use std::time;

pub mod common;

struct Points;

#[dope_fiber::service]
impl Points {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::Op;
        use sqlite::sql::Failure;
        use std::mem::forget;
        let mut tx = db.begin().await?;
        assert!(db.begin().exclusive().now_or_never().await.is_none());
        shop::Item::put(4).run(&tx).await?;
        let mut point = tx.savepoint().await?;
        shop::Item::put(5).run(&point).await?;
        point.rollback().await?;
        shop::Item::put(5).run(&point).await?;
        let child = point.savepoint().await?;
        shop::Item::put(6).run(&child).await?;
        drop(child);
        point.release().await?;
        let point = tx.savepoint().await?;
        shop::Item::put(7).run(&point).await?;
        forget(point);
        assert_eq!(shop::Item::ids().run(&tx).await?, [1, 2, 3, 4, 5]);
        tx.commit().await?;
        let tx = db.begin().exclusive().await?;
        shop::Item::put(8).run(&tx).await?;
        drop(tx.commit());
        let tx = db.begin().immediate().await?;
        shop::Item::put(8).run(&tx).await?;
        let end = tx.resolve(Err::<(), _>("no")).await;
        assert!(matches!(end, Err(Failure::Step("no"))), "{end:?}");
        let tx = db.begin().await?;
        shop::Item::put(8).run(&tx).await?;
        let end = tx.resolve(Ok::<_, &str>(8)).await;
        assert!(matches!(end, Ok(8)), "{end:?}");
        assert_eq!(shop::Item::ids().run(db).await?, [1, 2, 3, 4, 5, 8]);
        Ok(())
    }
}

#[test]
fn points() -> Result<(), dope_fiber::Exit> {
    let (_dir, config) = common::file("points");
    config.run(Points)
}

struct Refused;

#[dope_fiber::service]
impl Refused {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        let tx = db.begin().immediate().await?;
        let end = shop::Item::both(4, 3).run(&tx).await;
        assert!(end.is_err_and(|end| end.is_unique_violation() && !end.is_foreign_key_violation()));
        assert_eq!(shop::Item::ids().run(&tx).await?, [1, 2, 3], "one of two");
        shop::Item::put(4).run(&tx).await?;
        shop::Item::part(9).run(&tx).await?;
        let end = tx.commit().await;
        assert!(end.is_err_and(|end| end.is_foreign_key_violation()));
        assert_eq!(shop::Item::ids().run(db).await?, [1, 2, 3]);
        let end = shop::Item::part(9).run(db).await;
        assert!(end.is_err_and(|end| end.is_foreign_key_violation() && !end.is_unique_violation()));
        Ok(())
    }
}

/// SQLite refuses a statement, or the whole at its end
#[test]
fn refused() -> Result<(), dope_fiber::Exit> {
    let (_dir, config) = common::file("refused");
    config.run(Refused)
}

struct Undone;

#[dope_fiber::service]
impl Undone {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::Op;
        let end = shop::Item::mark(1).run(db).await;
        assert!(matches!(end, Err(sqlite::Error::Many)), "{end:?}");
        let end = shop::Item::marks().run(db).await;
        assert!(matches!(end, Err(sqlite::Error::Rows)), "{end:?}");
        assert_eq!(shop::Item::seen().run(db).await?, [0; 0]);
        assert!(shop::Item::flood().run(db).now_or_never().await.is_none());
        assert_eq!(shop::Item::count().run(db).await?, 3);
        // in a transaction all before it goes too, and whoever goes on is told
        let tx = db.begin().await?;
        assert_eq!(shop::Item::mark(3).run(&tx).await?, 3);
        let end = shop::Item::mark(1).run(&tx).await;
        assert!(matches!(end, Err(sqlite::Error::Many)), "{end:?}");
        for end in [
            shop::Item::count().run(&tx).await.map(drop),
            tx.commit().await,
        ] {
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        }
        assert_eq!(shop::Item::seen().run(db).await?, [0; 0]);
        // in a savepoint only what it has written, and it begins anew
        let mut tx = db.begin().await?;
        assert_eq!(shop::Item::mark(3).run(&tx).await?, 3);
        let mut point = tx.savepoint().await?;
        for _ in 0..2 {
            shop::Item::put(4).run(&point).await?;
            assert!(
                shop::Item::flood()
                    .run(&point)
                    .now_or_never()
                    .await
                    .is_none()
            );
            let end = shop::Item::count().run(&point).await;
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
            point.rollback().await?;
        }
        assert!(
            shop::Item::flood()
                .run(&point)
                .now_or_never()
                .await
                .is_none()
        );
        let end = point.release().await;
        assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        assert_eq!(shop::Item::count().run(&tx).await?, 3);
        tx.commit().await?;
        assert_eq!(shop::Item::seen().run(db).await?, [3]);
        Ok(())
    }
}

/// a write whose answer cannot be given, or that nobody waits for any longer, has not been
#[test]
fn undone() -> Result<(), dope_fiber::Exit> {
    let (_dir, mut config) = common::file("undone");
    config.limits.rows = 2;
    config.limits.hold = time::Duration::from_secs(10);
    config.run(Undone)
}

struct Late;

/// of one whose time is over: it may still have been, and his error says so
fn is_sent<T>(end: Result<T, sqlite::Error>) -> bool {
    use dope::{Away, Unsure};
    use std::error::Error as _;
    let Some(error @ sqlite::Error::Elapsed(late)) = end.err() else {
        panic!("nobody was too late")
    };
    let cause = error.source().expect("a cause");
    assert_eq!(
        (cause.is::<Unsure>(), cause.is::<Away>()),
        (late.sent, !late.sent)
    );
    late.sent
}

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::several::TryJoin;
        let limit = time::Duration::from_millis(20);
        let slow = || {
            use dope_fiber::{ask::part::Safe, block, time::sleep};
            Safe(block! {
                sleep(time::Duration::from_secs(9)).await;
                Ok::<(), sqlite::Error>(())
            })
        };
        let read = (shop::Item::count().run(db), slow()).try_join();
        assert!(!is_sent(read.timeout(limit).await));
        let write = (shop::Item::mark(3).run(db), slow()).try_join();
        assert!(is_sent(write.timeout(limit).await));
        let undone = (shop::Item::flood().run(db), slow()).try_join();
        let end = undone.timeout(time::Duration::ZERO).await;
        assert!(!is_sent(end));
        let tx = db.begin().await?;
        let within = (shop::Item::put(4).run(&tx), slow()).try_join();
        assert!(!is_sent(within.timeout(limit).await), "it is not committed");
        let commit = (tx.commit(), slow()).try_join();
        assert!(is_sent(commit.timeout(limit).await));
        assert_eq!(shop::Item::ids().run(db).await?, [1, 2, 3, 4]);
        assert_eq!(shop::Item::seen().run(db).await?, [3]);
        Ok(())
    }
}

#[test]
fn late() -> Result<(), dope_fiber::Exit> {
    let (_dir, mut config) = common::file("late");
    config.limits.hold = time::Duration::from_secs(10);
    config.run(Late)
}
