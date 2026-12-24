use sqlite::Query as _;

pub mod common;

#[derive(sqlite::Table)]
#[table("readings")]
pub struct Reading {
    pub id: i64,
    pub bucket: i32,
    pub value: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE readings(id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, value INTEGER NOT NULL)"
])])]
impl Reading {
    pub fn put(id: i64, bucket: i32, value: i64) -> u64 {
        Self::insert(|r| {
            r.id = id;
            r.bucket = bucket;
            r.value = value;
        })
        .on_conflict(|r| r.id)
        .do_nothing()
    }

    pub fn skip(bucket: i32, offset: i64) -> i64 {
        Self::select(|r| r.value)
            .filter(|r| r.bucket == bucket)
            .order_by(|r| r.id)
            .limit(1)
            .offset(offset)
    }

    pub fn peers() -> Stream<(i64, i64)> {
        Self::select(|a, b| (a.id, b.id)).join::<Reading>(|a, b| a.bucket == b.bucket)
    }

    pub fn outer() -> Vec<(Self, Option<Self>)> {
        Self::select().left_join::<Reading>(|a, b| a.id == b.id)
    }

    pub fn adjust(bucket: i32, value: i64) -> Option<(i64, i64)> {
        Self::update(|r| r.value = value)
            .filter(|r| {
                r.id == Self::select(|x| x.id)
                    .filter(|x| x.bucket == bucket)
                    .order_by(|x| x.id)
                    .limit(1)
            })
            .returning(|r| (r.id, r.value))
    }

    pub fn copy(min: i64) -> u64 {
        Self::insert(
            |r| (r.id, r.bucket, r.value),
            Self::select(|r| (r.id, r.bucket, r.value)).filter(|r| r.id >= min),
        )
        .on_conflict()
        .do_nothing()
    }

    pub fn change() -> u64 {
        Self::update(|r, x| r.value = x.value)
            .from::<Reading>()
            .filter(|r, x| r.id == x.id)
    }

    pub fn is_known() -> bool {
        exists(
            Self::select(|r| r.id)
                .filter(|r| r.value > 0)
                .filter(|r| r.bucket > 0),
        )
    }

    pub fn sides() -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
        Self::select(|a, b, c| (a.id, b.id, c.id))
            .right_join::<Reading>(|a, b| a.id == b.id)
            .full_join::<Reading>(|a, b, c| b.id == c.id)
    }

    pub fn sets() -> Vec<i32> {
        Self::select_distinct(|r| r.bucket)
            .except(
                Self::select(|r| r.bucket)
                    .intersect(Self::select(|r| r.bucket).union_all(Self::select(|r| r.bucket))),
            )
            .order_by(|r| r.bucket.desc().nulls_last())
            .limit(20)
            .offset(1)
    }
}

#[test]
fn texts() {
    assert_eq!(
        reading::Put::SQL,
        r#"INSERT INTO "readings" AS q0 ("id","bucket","value") VALUES (?1,?2,?3) ON CONFLICT ("id") DO NOTHING"#
    );
    assert_eq!(
        reading::Skip::SQL,
        r#"SELECT q0."value" FROM "readings" AS q0 WHERE q0."bucket" = ?1 ORDER BY q0."id" LIMIT 1 OFFSET ?2"#
    );
    assert_eq!(
        reading::Peers::SQL,
        r#"SELECT q0."id",q1."id" FROM "readings" AS q0 INNER JOIN "readings" AS q1 ON q0."bucket" = q1."bucket""#
    );
    assert_eq!(
        reading::Outer::SQL,
        r#"SELECT q0."id",q0."bucket",q0."value",q1."id",q1."bucket",q1."value" FROM "readings" AS q0 LEFT JOIN "readings" AS q1 ON q0."id" = q1."id""#
    );
    assert_eq!(
        reading::Adjust::SQL,
        r#"UPDATE "readings" AS q0 SET "value" = ?1 WHERE q0."id" = (SELECT q1."id" FROM "readings" AS q1 WHERE q1."bucket" = ?2 ORDER BY q1."id" LIMIT 1) RETURNING "id","value""#
    );
    assert_eq!(
        reading::Copy::SQL,
        r#"INSERT INTO "readings" AS q0 ("id","bucket","value") SELECT q0."id",q0."bucket",q0."value" FROM "readings" AS q0 WHERE q0."id" >= ?1 ON CONFLICT DO NOTHING"#
    );
    assert_eq!(
        reading::Change::SQL,
        r#"UPDATE "readings" AS q0 SET "value" = q1."value" FROM "readings" AS q1 WHERE q0."id" = q1."id""#
    );
    assert_eq!(
        reading::IsKnown::SQL,
        r#"SELECT EXISTS (SELECT q0."id" FROM "readings" AS q0 WHERE q0."value" > 0 AND q0."bucket" > 0)"#
    );
    assert_eq!(
        reading::Sides::SQL,
        r#"SELECT q0."id",q1."id",q2."id" FROM "readings" AS q0 RIGHT JOIN "readings" AS q1 ON q0."id" = q1."id" FULL JOIN "readings" AS q2 ON q1."id" = q2."id""#
    );
    assert_eq!(
        reading::Sets::SQL,
        r#"SELECT DISTINCT q0."bucket" FROM "readings" AS q0 EXCEPT SELECT * FROM (SELECT q0."bucket" FROM "readings" AS q0 INTERSECT SELECT * FROM (SELECT q0."bucket" FROM "readings" AS q0 UNION ALL SELECT q0."bucket" FROM "readings" AS q0) AS arm) AS arm ORDER BY 1 DESC NULLS LAST LIMIT 20 OFFSET 1"#
    );
}

/// SQLite takes each of the texts, and gives what they say
#[test]
fn rows() -> Result<(), sqlite::Error> {
    use crate::common::file;
    let (_dir, config) = file("model");
    let stage = config.stage::<Reading>()?;
    for (id, bucket, value) in [(1, 7, 10), (2, 7, 20), (3, 8, 30)] {
        assert_eq!(Reading::put(id, bucket, value).run(&stage)?, 1);
    }
    assert_eq!(Reading::put(3, 9, 40).run(&stage)?, 0);
    assert_eq!(Reading::skip(7, 1).run(&stage)?, 20);
    let outer = Reading::outer().run(&stage)?;
    assert!(
        outer
            .iter()
            .all(|(a, b)| b.as_ref().is_some_and(|b| b.id == a.id))
    );
    assert_eq!(Reading::adjust(7, 11).run(&stage)?, Some((1, 11)));
    assert_eq!(Reading::copy(1).run(&stage)?, 0);
    assert_eq!(Reading::change().run(&stage)?, 3);
    assert!(Reading::is_known().run(&stage)?);
    let sides = Reading::sides().run(&stage)?;
    assert_eq!(sides, [1, 2, 3].map(|id| (Some(id), Some(id), Some(id))));
    assert_eq!(Reading::sets().run(&stage)?, [0; 0]);
    Ok(())
}
