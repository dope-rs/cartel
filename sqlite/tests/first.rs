pub mod common;

#[derive(sqlite::Table)]
#[table("vault")]
pub struct Entry {
    id: i64,
    name: String,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE vault(id INTEGER PRIMARY KEY,name TEXT NOT NULL)"
])])]
impl Entry {
    fn insert(row: &Entry) {
        Self::insert(row)
    }

    fn count() -> i64 {
        Self::select(|r| count())
    }

    fn names() -> Stream<String> {
        Self::select(|r| r.name).order_by(|r| r.id)
    }
}

struct Vault;

#[dope_fiber::service]
impl Vault {
    async fn serve(&mut self, db: sqlite::Database<Entry>) -> Result<(), sqlite::Error> {
        use sqlite::sql::Failure;
        let mut tx = db.begin().await?;
        let point = tx.savepoint().await?;
        Entry::insert(&Entry {
            id: 2,
            name: "second".into(),
        })
        .run(&point)
        .await?;
        point.release().await?;
        let total = Entry::count().run(&tx).await;
        assert!(matches!(tx.resolve(total).await, Ok(2)));
        let tx = db.begin().immediate().await?;
        Entry::insert(&Entry {
            id: 3,
            name: "gone".into(),
        })
        .run(&tx)
        .await?;
        assert!(matches!(
            tx.resolve(Err::<(), _>(sqlite::Error::Missing)).await,
            Err(Failure::Step(sqlite::Error::Missing))
        ));
        let mut rows = Entry::names().run(db);
        assert_eq!(rows.next().await?, Some("first"));
        assert_eq!(rows.next().await?, Some("second"));
        assert_eq!(rows.next().await?, None);
        Ok(())
    }
}

#[test]
fn first() -> Result<(), sqlite::Error> {
    use crate::common::file;
    let (_dir, config) = file("vault");
    let staged = config.stage::<Entry>()?;
    Entry::insert(&Entry {
        id: 1,
        name: "gone".into(),
    })
    .run(&staged)?;
    drop(staged);
    let staged = config.stage::<Entry>()?;
    assert_eq!(Entry::count().run(&staged)?, 0);
    Entry::insert(&Entry {
        id: 1,
        name: "first".into(),
    })
    .run(&staged)?;
    staged.commit()?;
    config.run(Vault).expect("worker")
}
