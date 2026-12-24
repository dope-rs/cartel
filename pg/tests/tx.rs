pub mod common;

#[derive(pg::Table)]
#[table("funds")]
pub struct Fund {
    pub id: i32,
    pub amount: i32,
}

#[pg::queries]
impl Fund {
    fn add(id: i32, delta: i32) -> u64 {
        "UPDATE funds SET amount = amount + $2 WHERE id = $1"
    }

    fn seat(id: i32) -> u64 {
        "INSERT INTO seats VALUES ($1)"
    }

    fn totals() -> Vec<i32> {
        "SELECT amount FROM funds ORDER BY id"
    }

    fn level() -> String {
        "SHOW transaction_isolation"
    }

    fn reads() -> String {
        "SHOW transaction_read_only"
    }

    fn defers() -> String {
        "SHOW transaction_deferrable"
    }

    fn pid() -> i32 {
        "SELECT pg_backend_pid()"
    }

    fn hurry() {
        "SET LOCAL statement_timeout = '40ms'"
    }

    fn guard(key: i64) {
        "SELECT pg_advisory_xact_lock($1)"
    }

    fn hour() -> i32 {
        "SELECT 1 FROM pg_sleep(3600)"
    }

    fn crawl() -> Stream<i32> {
        "SELECT 1 FROM pg_sleep(3600)"
    }

    fn endless() -> i64 {
        "SELECT generate_series(1, 3600000000000)"
    }

    fn wait() -> i32 {
        "SELECT 1 FROM pg_sleep(0.1)"
    }
}

const BUSY: &str = "SELECT query FROM pg_stat_activity
    WHERE state = 'active' AND query LIKE '%3600%' AND pid <> pg_backend_pid()";

struct Bank(common::Session);

#[dope_fiber::service]
impl Bank {
    async fn serve(&mut self, db: pg::Database<Fund>) -> Result<(), common::Error> {
        use dope::timer::Span;
        use dope_manifold::desk::Miss;
        use pg::{Error, Fault, sql::Failure};

        let tx = db.begin().read_committed().await?;
        assert_eq!(Fund::level().run(&tx).await?, "read committed");
        assert_eq!(Fund::reads().run(&tx).await?, "off");
        Fund::add(1, -4).run(&tx).await?;
        let work = Fund::add(2, 4).run(&tx).await;
        assert!(matches!(tx.resolve(work).await, Ok(1)));
        assert_eq!(Fund::totals().run(db).await?, [6, 14]);

        let tx = db.begin().await?;
        Fund::add(2, -3).run(&tx).await?;
        let work = Fund::add(1, -9).run(&tx).await;
        assert!(matches!(tx.resolve(work).await,
            Err(Failure::Step(Error::Database(report))) if report.code() == "23514"));
        assert_eq!(Fund::totals().run(db).await?, [6, 14]);

        let tx = db.begin().await?;
        assert_eq!(Fund::seat(1).run(&tx).await?, 1);
        assert_eq!(Fund::seat(1).run(&tx).await?, 1);
        let end = tx.commit().await;
        assert!(end.is_err_and(|error| error.is_unique_violation()));

        let tx = db.begin().serializable().read_only().deferrable().await?;
        assert_eq!(Fund::level().run(&tx).await?, "serializable");
        assert_eq!(Fund::reads().run(&tx).await?, "on");
        assert_eq!(Fund::defers().run(&tx).await?, "on");
        assert!(matches!(Fund::add(1, 1).run(&tx).await,
            Err(Error::Database(report)) if report.code() == "25006"));
        assert_eq!(tx.commit().await, Err(Error::Aborted));

        let tx = db.begin().await?;
        Fund::hurry().run(&tx).await?;
        Fund::guard(7).run(&tx).await?;
        assert!(matches!(Fund::wait().run(&tx).await,
            Err(Error::Database(report)) if report.code() == "57014"));
        tx.rollback().await?;
        assert_eq!(Fund::wait().run(db).await?, 1);

        let tx = db.begin().repeatable_read().await?;
        assert_eq!(Fund::level().run(&tx).await?, "repeatable read");
        assert_eq!(Fund::totals().run(&tx).await?, [6, 14]);
        self.0
            .ask("UPDATE funds SET amount = amount + 1 WHERE id = 1")?;
        assert!(matches!(Fund::add(1, 1).run(&tx).await,
            Err(error) if error.is_serialization_failure()));
        tx.rollback().await?;

        let mut tx = db.begin().await?;
        let mut outer = tx.savepoint().await?;
        Fund::add(1, 1).run(&outer).await?;
        {
            let inner = outer.savepoint().await?;
            Fund::add(2, 2).run(&inner).await?;
        }
        assert_eq!(Fund::totals().run(&outer).await?, [8, 14]);
        outer.rollback().await?;
        assert_eq!(Fund::totals().run(&outer).await?, [7, 14]);
        outer.release().await?;
        {
            let point = tx.savepoint().await?;
            Fund::add(1, 5).run(&point).await?;
        }
        assert_eq!(Fund::totals().run(&tx).await?, [7, 14]);
        tx.commit().await?;

        let mut tx = db.begin().await?;
        let mut first = tx.savepoint().await?;
        let mut levels = [const { None }; 254];
        let mut last = &mut first;
        for level in &mut levels {
            last = level.insert(last.savepoint().await?);
        }
        assert!(matches!(last.savepoint().await, Err(Error::Depth)));
        tx.rollback().await?;

        let tx = db.begin().await?;
        let pid = Fund::pid().run(&tx).await?;
        let pair = (
            Fund::pid().run(&tx).into_owned(),
            Fund::pid().run(&tx).into_owned(),
        );
        assert_eq!(pair.join().await, (Ok(pid), Ok(pid)));
        Fund::add(2, 1).run(&tx).await?;
        assert!(matches!(
            Fund::wait().run(&tx).timeout(Span::ms(10)).await,
            Err(Error::Late(_))
        ));
        drop(tx);
        assert_ne!(Fund::pid().run(db).await?, pid);
        assert_eq!(Fund::totals().run(db).await?, [7, 14]);

        assert_eq!(Fund::endless().run(db).await, Err(Error::Many));
        let mut rows = Fund::crawl().run(db);
        assert!(matches!(
            rows.next().timeout(Span::ms(50)).await,
            Err(Error::Late(_))
        ));
        drop(rows);
        assert!(matches!(
            Fund::hour().run(db).timeout(Span::ms(50)).await,
            Err(Error::Late(_))
        ));
        assert_eq!(
            Fund::totals().run(db).timeout(Span::ms(4_000)).await?,
            [7, 14]
        );
        let tx = db.begin().await?;
        let pid = Fund::pid().run(&tx).await?;
        assert!(matches!(
            Fund::hour().run(&tx).timeout(Span::ms(50)).await,
            Err(Error::Late(_))
        ));
        tx.rollback().timeout(Span::ms(4_000)).await?;
        for left in (0..40).rev() {
            use dope_fiber::time::sleep;
            let busy = self.0.ask(BUSY)?;
            if busy.is_empty() {
                break;
            }
            assert_ne!(left, 0, "{busy}");
            sleep(Span::ms(100)).await;
        }
        let lives = format!("SELECT count(*) FROM pg_stat_activity WHERE pid = {pid}");
        assert_eq!(self.0.ask(&lives)?, "1");

        let tx = db.begin().await?;
        let other = db.begin().await?;
        let held = [Fund::pid().run(&tx).await?, Fund::pid().run(&other).await?];
        let free = Fund::pid().run(db).timeout(Span::ms(2_000)).await?;
        assert!(held[0] != held[1] && !held.contains(&free));
        other.rollback().await?;

        let kill = format!("SELECT pg_terminate_backend({}, 5000)", held[0]);
        assert_eq!(self.0.ask(&kill)?, "t");
        let lost = Error::Fault(Fault::Miss(Miss::Lost));
        let work = Fund::pid().run(&tx).await;
        assert_eq!(Fund::pid().run(&tx).await, Err(lost));
        assert!(matches!(
            tx.resolve(work).await,
            Err(Failure::Both {
                cause: Error::Fault(Fault::Denied(Error::Database(report))),
                finish: Error::Fault(Fault::Miss(Miss::Lost))
            }) if report.code() == "57P01"
        ));
        Ok(())
    }
}

#[test]
fn bank() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE seats(id int UNIQUE DEFERRABLE INITIALLY DEFERRED);
         CREATE TABLE funds(id int PRIMARY KEY, amount int CHECK(amount >= 0));
         INSERT INTO funds VALUES (1,10),(2,10)",
    )?;
    let admin = common::Session::open(&server)?;
    server.config().run(Bank(admin)).expect("worker")
}
