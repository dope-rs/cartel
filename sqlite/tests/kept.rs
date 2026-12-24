pub mod common;

#[derive(sqlite::Table)]
#[table("jobs")]
pub struct Job {
    id: i64,
    room: i64,
    note: Option<String>,
    done: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE jobs(id INTEGER PRIMARY KEY, room INTEGER, note TEXT, done INTEGER)",
    "INSERT INTO jobs VALUES (1, 7, 'one', 0), (2, 7, 'two', 0), (3, 8, NULL, 0), (4, 9, '', 0)"
])])]
impl Job {
    fn done() -> Vec<i64> {
        Self::select(|j| j.id).filter(|j| j.done > 0)
    }

    fn one(room: i64) -> i64 {
        Self::update(|j| j.done = 1)
            .filter(|j| j.room == room)
            .returning(|j| j.id)
    }

    fn first(room: i64) -> Option<i64> {
        "UPDATE jobs SET done = 1 WHERE room = $1 RETURNING id"
    }

    fn gone(room: i64) -> Option<i64> {
        Self::delete()
            .filter(|j| j.room == room)
            .returning(|j| j.id)
    }

    fn note(id: i64) -> String {
        "UPDATE jobs SET done = 1 WHERE id = $1 RETURNING note"
    }

    fn notes() -> Vec<String> {
        "UPDATE jobs SET done = 1 RETURNING note"
    }

    fn all() -> Vec<i64> {
        Self::update(|j| j.done = 1).returning(|j| j.id)
    }

    fn each() -> Rows<i64> {
        "SELECT id FROM jobs"
    }

    fn count() -> i64 {
        "SELECT count(*) FROM jobs"
    }

    fn flood() -> Vec<i64> {
        "WITH RECURSIVE r(i) AS (VALUES(10) UNION ALL SELECT i + 1 FROM r WHERE i < 200000)
         INSERT INTO jobs SELECT i, 1, '', 0 FROM r RETURNING id"
    }
}

struct Kept;

#[dope_fiber::service]
impl Kept {
    async fn serve(&mut self, db: sqlite::Database<Job>) -> Result<(), sqlite::Error> {
        use sqlite::value::Cause;
        assert!(matches!(
            Job::one(7).run(db).await,
            Err(sqlite::Error::Many)
        ));
        assert_eq!(Job::done().run(db).await?, [0; 0], "one");
        assert!(matches!(
            Job::first(7).run(db).await,
            Err(sqlite::Error::Many)
        ));
        assert_eq!(Job::done().run(db).await?, [0; 0], "first");
        assert!(matches!(
            Job::gone(7).run(db).await,
            Err(sqlite::Error::Many)
        ));
        assert_eq!(Job::count().run(db).await?, 4, "gone");
        let note = Job::note(3).run(db).await;
        assert!(
            matches!(note, Err(sqlite::Error::Value(Cause::Null))),
            "{note:?}"
        );
        assert_eq!(Job::done().run(db).await?, [0; 0], "note");
        let notes = Job::notes().run(db).await;
        assert!(
            matches!(notes, Err(sqlite::Error::Value(Cause::Null))),
            "{notes:?}"
        );
        assert_eq!(Job::done().run(db).await?, [0; 0], "notes");
        assert!(matches!(Job::all().run(db).await, Err(sqlite::Error::Rows)));
        assert_eq!(Job::done().run(db).await?, [0; 0], "all");
        assert!(Job::flood().run(db).now_or_never().await.is_none());
        assert_eq!(Job::count().run(db).await?, 4, "given up");
        let tx = db.begin().await?;
        assert_eq!(Job::one(8).run(&tx).await?, 3);
        assert!(matches!(
            Job::one(7).run(&tx).await,
            Err(sqlite::Error::Many)
        ));
        for end in [Job::count().run(&tx).await.map(drop), tx.commit().await] {
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        }
        assert_eq!(Job::done().run(db).await?, [0; 0], "one of a transaction");
        assert_eq!(Job::one(8).run(db).await?, 3);
        assert_eq!(Job::done().run(db).await?, [3]);
        let mut each = Job::each().run(db).await?;
        for id in 1..=3 {
            assert_eq!(each.next().transpose()?, Some(id));
        }
        assert!(matches!(each.next(), Some(Err(sqlite::Error::Rows))));
        assert!(each.next().is_none());
        Ok(())
    }
}

struct Given;

#[dope_fiber::service]
impl Given {
    async fn serve(&mut self, db: sqlite::Database<Job>) -> Result<(), sqlite::Error> {
        let tx = db.begin().await?;
        assert_eq!(Job::one(8).run(&tx).await?, 3);
        let end = Job::flood()
            .run(&tx)
            .timeout(std::time::Duration::ZERO)
            .await;
        assert!(
            matches!(&end, Err(sqlite::Error::Elapsed(late)) if !late.sent),
            "{end:?}"
        );
        for end in [Job::count().run(&tx).await.map(drop), tx.commit().await] {
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        }
        assert_eq!(Job::done().run(db).await?, [0; 0], "a transaction");
        let mut tx = db.begin().await?;
        assert_eq!(Job::one(8).run(&tx).await?, 3);
        let mut point = tx.savepoint().await?;
        for _ in 0..2 {
            assert_eq!(Job::one(9).run(&point).await?, 4);
            assert!(Job::flood().run(&point).now_or_never().await.is_none());
            let end = Job::count().run(&point).await;
            assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
            point.rollback().await?;
            assert_eq!(Job::done().run(&point).await?, [3], "a point begins anew");
        }
        assert!(Job::flood().run(&point).now_or_never().await.is_none());
        let end = point.release().await;
        assert!(matches!(end, Err(sqlite::Error::Aborted)), "{end:?}");
        assert_eq!(Job::done().run(&tx).await?, [3], "the point alone");
        assert_eq!(Job::count().run(&tx).await?, 4);
        tx.commit().await?;
        assert_eq!(Job::done().run(db).await?, [3]);
        Ok(())
    }
}

#[test]
fn given() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("given");
    config.limits.hold = std::time::Duration::from_secs(10);
    config.run(Given).expect("worker")
}

struct Late;

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, db: sqlite::Database<Job>) -> Result<(), sqlite::Error> {
        use dope_fiber::{several::TryJoin, time::Elapsed};
        let limit = std::time::Duration::from_millis(20);
        let slow = || {
            use dope_fiber::{ask::part::Safe, block};
            Safe(block! {
                use dope_fiber::time::sleep;
                sleep(std::time::Duration::from_secs(9)).await;
                Ok::<(), sqlite::Error>(())
            })
        };
        let sent = |end: Option<sqlite::Error>| match end {
            Some(sqlite::Error::Elapsed(Elapsed { sent })) => sent,
            end => panic!("{end:?}"),
        };
        let end = (Job::count().run(db), slow()).try_join().timeout(limit);
        assert!(!sent(end.await.err()), "a read");
        let end = (Job::one(8).run(db), slow()).try_join().timeout(limit);
        assert!(sent(end.await.err()), "a write");
        assert_eq!(Job::done().run(db).await?, [3]);
        let end = (Job::flood().run(db), slow())
            .try_join()
            .timeout(std::time::Duration::ZERO);
        assert!(!sent(end.await.err()), "a write that is undone");
        assert_eq!(Job::count().run(db).await?, 4);
        let tx = db.begin().await?;
        let end = (Job::one(9).run(&tx), slow()).try_join().timeout(limit);
        assert!(!sent(end.await.err()), "a write that is not committed");
        let end = (tx.commit(), slow()).try_join().timeout(limit);
        assert!(sent(end.await.err()), "COMMIT");
        assert_eq!(Job::done().run(db).await?, [3, 4]);
        Ok(())
    }
}

#[test]
fn late() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("late");
    config.limits.hold = std::time::Duration::from_secs(10);
    config.run(Late).expect("worker")
}

#[test]
fn kept() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("kept");
    config.limits.rows = 3;
    config.limits.hold = std::time::Duration::from_secs(10);
    config.run(Kept).expect("worker")
}
