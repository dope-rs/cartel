//! what a transaction asks of PostgreSQL, and how it ends

pub mod common;

#[derive(pg::Table)]
#[table("marks")]
pub struct Mark {
    pub id: i32,
}

#[pg::queries]
impl Mark {
    fn put(id: i32) {
        Self::insert(|m| m.id = id)
    }

    fn all() -> Vec<i32> {
        Self::select(|m| m.id).order_by(|m| m.id)
    }

    /// its level, whether it only reads, and whether it waits for a quiet moment
    fn state() -> (String, String, String) {
        "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only'),
                current_setting('transaction_deferrable')"
    }
}

struct Work;

impl Work {
    #[dope_fiber::fiber]
    async fn state(tx: pg::Transaction<Mark>) -> Result<String, pg::Error> {
        let (level, reads, waits) = Mark::state().run(&tx).await?;
        tx.commit().await?;
        Ok(format!("{level}, {reads}, {waits}"))
    }
}

#[dope_fiber::service]
impl Work {
    async fn serve(&mut self, db: pg::Database<Mark>) -> Result<(), pg::Error> {
        use pg::sql::Failure;
        for (tx, state) in [
            (db.begin().await?, "read committed, off, off"),
            (
                db.begin().read_committed().read_only().await?,
                "read committed, on, off",
            ),
            (
                db.begin().repeatable_read().await?,
                "repeatable read, off, off",
            ),
            (db.begin().serializable().await?, "serializable, off, off"),
        ] {
            assert_eq!(Self::state(tx).await?, state);
        }
        let quiet = db.begin().serializable().read_only().deferrable();
        assert_eq!(Self::state(quiet.await?).await?, "serializable, on, on");

        let tx = db.begin().await?;
        let step = Mark::put(1).run(&tx).await;
        assert!(tx.resolve(step).await.is_ok());
        let tx = db.begin().await?;
        Mark::put(2).run(&tx).await?;
        let step = Mark::put(1).run(&tx).await;
        let end = tx.resolve(step).await;
        assert!(matches!(end, Err(Failure::Step(why)) if why.is_unique_violation()));

        let mut tx = db.begin().await?;
        let mut first = tx.savepoint().await?;
        let mut levels = [const { None }; 254];
        let mut last = &mut first;
        for level in &mut levels {
            last = level.insert(last.savepoint().await?);
        }
        assert!(matches!(last.savepoint().await, Err(pg::Error::Depth)));
        Mark::put(3).run(&*last).await?;
        tx.commit().await?;
        assert_eq!(Mark::all().run(db).await?, [1]);
        Ok(())
    }
}

#[test]
fn work() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start("CREATE TABLE marks (id int PRIMARY KEY)")?;
    server.config().run(Work).expect("answers");
    Ok(())
}
