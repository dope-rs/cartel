use sqlite::Query as _;

pub mod common;

#[derive(sqlite::Table)]
#[table("items")]
pub struct Item {
    id: i64,
    name: Option<String>,
    cost: i64,
}

#[derive(sqlite::Table)]
#[table("notes")]
pub struct Note {
    id: i64,
    text: String,
}

#[sqlite::queries]
impl Note {
    const IDS: &str = r#"SELECT id AS "$1" FROM notes AS [$2] -- $3"#;

    fn ids() -> Stream<i64> {
        Self::IDS
    }

    fn insert(note: &Note) {
        Self::insert(note)
    }

    fn remove(id: i64) -> Option<Self> {
        Self::delete().filter(|n| n.id == id).returning()
    }
}

#[sqlite::queries(user_version=1,migrations=&[(0,&[
    "CREATE TABLE items(id INTEGER PRIMARY KEY,name TEXT,cost INTEGER NOT NULL)",
    "CREATE TABLE notes(id INTEGER PRIMARY KEY,text TEXT NOT NULL)"
])])]
impl Item {
    fn insert(item: &Item) {
        Self::insert(item)
    }

    fn find(id: i64) -> Self {
        Self::select().filter(|i| i.id == id)
    }

    fn save(id: i64, cost: i64) {
        concat!(
            "UPDATE items SET cost = $2 ",
            "WHERE id = $1 AND '$3' = '$3' /* $4 */"
        )
    }

    fn alias(id: i64) -> Option<Option<String>> {
        Self::select(|i| i.name).filter(|i| i.id == id)
    }

    fn adjust(id: i64, cost: i64) -> u64 {
        Self::update(|i| i.cost = cost).filter(|i| i.id == id)
    }

    fn pairs() -> Vec<(i64, Option<Note>)> {
        Self::select(|i, n| (i.id, n))
            .left_join::<Note>(|i, n| i.id == n.id)
            .order_by(|i, n| i.id)
    }

    fn behind() -> Vec<(i64, Note, i64)> {
        Self::select(|i, n| (i.id, n, i.cost))
            .join::<Note>(|i, n| i.id == n.id)
            .union(Self::select(|i, n| (i.id, n, i.cost)).join::<Note>(|i, n| i.id == n.id))
            .order_by(|i, n| i.cost)
    }

    fn range(min: i64) -> Stream<i64> {
        let recent = with(Self::select().filter(|i| i.cost >= min));
        recent
            .select(|i| i.id)
            .union(Self::select(|i| i.id).filter(|i| i.cost == min))
            .order_by(|i| i.id)
    }

    fn sums() -> Vec<(i64, Option<i64>)> {
        Self::select(|i| (i.cost, sum(i.id)))
            .group_by(|i| i.cost)
            .order_by(|i| i.cost)
    }

    fn rank() -> Vec<(i64, i64)> {
        Self::select(|i| (i.id, row_number().over(partition_by(i.cost).order_by(i.id))))
            .order_by(|i| i.id)
    }

    fn put(item: &Item) -> u64 {
        Self::insert(item).on_conflict().do_nothing()
    }

    fn upsert(item: &Item) -> u64 {
        Self::insert(item)
            .on_conflict(|i| i.id)
            .do_update(|i, excluded| i.cost = excluded.cost)
            .filter(|i, excluded| i.cost != excluded.cost)
    }
}

#[sqlite::catalog(Item, Note)]
struct Db;

struct Work;

#[test]
fn queries() -> Result<(), sqlite::Error> {
    use crate::common::file;
    assert_eq!(
        item::Range::SQL,
        r#"WITH "recent" AS (SELECT q0."id",q0."name",q0."cost" FROM "items" AS q0 WHERE q0."cost" >= ?1) SELECT q0."id" FROM "recent" AS q0 UNION SELECT q0."id" FROM "items" AS q0 WHERE q0."cost" = ?1 ORDER BY 1"#
    );
    assert!(item::Behind::SQL.ends_with(" ORDER BY 4"));
    assert_eq!(
        item::Find::SQL,
        r#"SELECT q0."id",q0."name",q0."cost" FROM "items" AS q0 WHERE q0."id" = ?1"#
    );
    assert_eq!(
        item::Put::SQL,
        r#"INSERT INTO "items" AS q0 ("id","name","cost") VALUES (?1,?2,?3) ON CONFLICT DO NOTHING"#
    );
    assert_eq!(
        item::Adjust::SQL,
        r#"UPDATE "items" AS q0 SET "cost" = ?1 WHERE q0."id" = ?2"#
    );
    assert_eq!(
        item::Upsert::SQL,
        r#"INSERT INTO "items" AS q0 ("id","name","cost") VALUES (?1,?2,?3) ON CONFLICT ("id") DO UPDATE SET "cost" = EXCLUDED."cost" WHERE q0."cost" <> EXCLUDED."cost""#
    );
    let (_dir, config) = file("answer");
    config.run(Work).expect("worker")
}

#[dope_fiber::service]
impl Work {
    async fn serve(&mut self, db: sqlite::Database<Db>) -> Result<(), sqlite::Error> {
        let item = Item {
            id: 1,
            name: Some("first".into()),
            cost: 5,
        };
        Item::insert(&item).run(db).await?;
        assert_eq!(Item::put(&item).run(db).await?, 0);
        assert_eq!(Item::upsert(&item).run(db).await?, 0);
        Item::insert(&Item {
            id: 2,
            name: None,
            cost: 4,
        })
        .run(db)
        .await?;
        assert_eq!(Item::alias(1).run(db).await?, Some(Some("first".into())));
        assert_eq!(Item::alias(2).run(db).await?, Some(None));
        assert_eq!(Item::alias(3).run(db).await?, None);
        assert_eq!(Item::find(1).run(db).await?.cost, 5);
        assert!(matches!(
            Item::find(3).run(db).await,
            Err(sqlite::Error::Missing)
        ));
        assert!(matches!(
            Item::save(3, 5).run(db).await,
            Err(sqlite::Error::Missing)
        ));
        assert_eq!(Item::adjust(3, 5).run(db).await?, 0);
        Item::save(2, 6).run(db).await?;
        assert_eq!(
            Item::upsert(&Item {
                id: 2,
                name: None,
                cost: 5
            })
            .run(db)
            .await?,
            1
        );
        let mut rows = Item::range(5).run(db);
        assert_eq!(rows.next().await?, Some(1));
        assert_eq!(rows.next().await?, Some(2));
        assert_eq!(rows.next().await?, None);
        assert_eq!(Item::sums().run(db).await?, [(5, Some(3))]);
        assert_eq!(Item::rank().run(db).await?, [(1, 1), (2, 2)]);
        Note::insert(&Note {
            id: 1,
            text: "hello".into(),
        })
        .run(db)
        .await?;
        assert!(
            matches!(Item::pairs().run(db).await?.as_slice(),[(1,Some(n)),(2,None)] if n.text=="hello")
        );
        let mut ids = Note::ids().run(db);
        assert_eq!(ids.next().await?, Some(1));
        assert_eq!(ids.next().await?, None);
        assert!(matches!(Note::remove(1).run(db).await?,Some(n) if n.text=="hello"));
        Ok(())
    }
}
