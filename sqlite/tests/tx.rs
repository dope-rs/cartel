pub mod common;

#[derive(sqlite::Table)]
#[table("t")]
pub struct Db {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY)",
    "CREATE TABLE child(id REFERENCES t DEFERRABLE INITIALLY DEFERRED)"
])])]
impl Db {
    fn add(id: i64) {
        "INSERT INTO t VALUES($1)"
    }

    fn count() -> i64 {
        "SELECT count(*) FROM t"
    }

    fn child() {
        "INSERT INTO child VALUES(99)"
    }

    fn ids() -> Rows<i64> {
        "SELECT id FROM t ORDER BY id"
    }
}

struct Points;

#[dope_fiber::service]
impl Points {
    async fn serve(&mut self, db: sqlite::Database<Db>) -> Result<(), sqlite::Error> {
        use dope_fiber::Op;
        use std::mem::forget;
        let mut tx = db.begin().await?;
        assert!(db.begin().exclusive().now_or_never().await.is_none());
        Db::add(1).run(&tx).await?;
        let mut point = tx.savepoint().await?;
        Db::add(2).run(&point).await?;
        point.rollback().await?;
        Db::add(2).run(&point).await?;
        let child = point.savepoint().await?;
        Db::add(3).run(&child).await?;
        drop(child);
        {
            let mut rows = Db::ids().run(&point).await?;
            assert_eq!(rows.next().transpose()?, Some(1));
        }
        point.release().await?;
        let point = tx.savepoint().await?;
        Db::add(4).run(&point).await?;
        forget(point);
        assert_eq!(Db::count().run(&tx).await?, 2);
        tx.commit().await?;
        let tx = db.begin().exclusive().await?;
        Db::add(5).run(&tx).await?;
        drop(tx.commit());
        assert_eq!(Db::count().run(db).await?, 2);
        Ok(())
    }
}

#[test]
fn points() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("points");
    config.run(Points).expect("worker")
}

struct Failed;

#[dope_fiber::service]
impl Failed {
    async fn serve(&mut self, db: sqlite::Database<Db>) -> Result<(), sqlite::Error> {
        let tx = db.begin().immediate().await?;
        Db::add(1).run(&tx).await?;
        assert!(matches!(Db::add(1).run(&tx).await, Err(e) if e.is_unique_violation()));
        assert_eq!(Db::count().run(&tx).await?, 1);
        tx.rollback().await?;
        assert_eq!(Db::count().run(db).await?, 0);
        assert!(matches!(Db::child().run(db).await, Err(e) if e.is_foreign_key_violation()));
        let tx = db.begin().immediate().await?;
        Db::child().run(&tx).await?;
        assert!(matches!(tx.commit().await, Err(e) if e.is_foreign_key_violation()));
        Db::add(1).run(db).await
    }
}

#[test]
fn failed() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("failed");
    config.run(Failed).expect("worker")
}
