pub mod common;

use pg::Query as _;

#[derive(Debug, PartialEq)]
pub struct Message {
    pub id: i64,
    pub text: String,
}

#[derive(pg::Table, Debug, PartialEq)]
#[table("samples")]
#[column(label: String, data: Vec<u8>, day: pg::Date, time: pg::Timestamp, stamp: pg::Timestamptz, list: Vec<Option<i32>>)]
pub struct Sample {
    pub id: i64,
    pub small: i16,
    pub number: i32,
    pub wide: i64,
    pub real: f32,
    pub double: f64,
    pub flag: bool,
}

#[derive(pg::Columns, Debug, PartialEq)]
pub struct Extra {
    pub label: String,
    pub data: Vec<u8>,
    pub day: pg::Date,
    pub time: pg::Timestamp,
    pub stamp: pg::Timestamptz,
    pub list: Vec<Option<i32>>,
}

#[pg::queries]
impl Sample {
    fn save(s: &Sample, e: &Extra) -> u64 {
        Self::insert(|t| {
            t.id = s.id;
            t.small = s.small;
            t.number = s.number;
            t.wide = s.wide;
            t.real = s.real;
            t.double = s.double;
            t.flag = s.flag;
            t.label = &e.label;
            t.data = &e.data;
            t.day = e.day;
            t.time = e.time;
            t.stamp = e.stamp;
            t.list = &e.list;
        })
    }

    fn data() -> Vec<u8> {
        Self::select(|t| t.data)
    }

    fn docs() -> (pg::Jsonb<String>, Vec<Option<pg::Jsonb<String>>>) {
        "SELECT '{}'::jsonb, ARRAY['[1]'::jsonb, NULL]"
    }

    fn parts() -> (Sample, Extra) {
        "SELECT * FROM samples"
    }
}

#[derive(pg::Table)]
#[table("jobs")]
pub struct Job {
    pub id: i64,
    pub due: i64,
    pub done: bool,
}

#[pg::queries]
impl Job {
    fn load(ids: &[i64], dues: &[i64]) -> u64 {
        Self::insert(|j| (j.id, j.due), unnest((ids, dues)))
    }

    fn lend(ids: &[i64], dues: &[i64]) -> u64 {
        Self::insert(|j| (j.id, j.due), unnest((&ids, &dues)))
    }

    fn both(ids: &[i64], dues: &[i64], more: &[i64]) -> u64 {
        let moved = with(
            Self::update(|j, (id, due)| j.due = due)
                .from(unnest((ids, dues)))
                .filter(|j, (id, due)| j.id == id)
                .returning(|j, (id, due)| j.id),
        );
        Self::insert(|j| (j.id, j.due), unnest((more, dues)))
    }

    fn take() -> Option<i64> {
        Self::update(|j| j.done = true)
            .filter(|j| {
                j.id == Self::select(|j| j.id)
                    .filter(|j| !j.done)
                    .order_by(|j| j.due)
                    .limit(1)
                    .for_update()
                    .skip_locked()
            })
            .returning(|j| j.id)
    }

    fn defer(ids: &[i64], dues: &[i64]) -> u64 {
        Self::update(|j, (id, due)| j.due = due)
            .from(unnest((ids, dues)))
            .filter(|j, (id, due)| j.id == id)
    }

    fn pair() -> Option<i64> {
        Self::select(|j| j.id).filter(|j| {
            (j.id, j.due) == Self::select(|x| (x.id, x.due)).order_by(|x| x.id).limit(1)
        })
    }
}

#[derive(pg::Table)]
#[table("todos")]
pub struct Todo {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub done: bool,
}

pub struct Search {
    pub done: Option<bool>,
    pub detail: Option<String>,
    pub after: i64,
}

const CLEAR: &str =
    "WITH gone AS (DELETE FROM todos WHERE id = $1 RETURNING id) SELECT id FROM gone";

#[pg::queries]
impl Todo {
    fn insert(row: &Todo) -> u64 {
        Self::insert(row)
    }

    fn find(id: i64) -> Self {
        Self::select().filter(|t| t.id == id)
    }

    fn count() -> i64 {
        Self::select(|t| count())
    }

    fn search(q: &Search) -> Vec<i64> {
        Self::select(|t| t.id)
            .filter(|t| q.done.is_null() || t.done == q.done)
            .filter(|t| t.detail == &q.detail || (&q.detail).is_null())
            .filter(|t| t.id > q.after)
            .order_by(|t| t.id)
    }

    fn same(q: &Search) -> Vec<(i64, Option<bool>)> {
        Self::select(|t| (t.id, t.done == q.done))
            .filter(|t| q.done.is_null() || t.done == q.done)
            .order_by(|t| t.id)
    }

    fn all() -> Vec<Self> {
        Self::select()
    }

    fn rows() -> Rows<Self> {
        Self::select()
    }

    fn update(id: i64, detail: &str, done: bool) {
        Self::update(|t| {
            t.detail = detail;
            t.done = done;
        })
        .filter(|t| t.id == id)
    }

    fn finish(id: i64, state: bool) -> u64 {
        Self::update(|t| t.done = state).filter(|t| t.id == id)
    }

    fn named(name: &str) -> Rows<Todo> {
        Self::select().filter(|t| t.detail == name)
    }

    fn message(id: i64) -> Message {
        Self::select(|t| Message {
            id: t.id,
            text: t.detail,
        })
        .filter(|t| t.id == id)
    }

    fn raw(id: i64) -> Row<Todo> {
        "SELECT id,description,done FROM todos WHERE id = $1"
    }

    fn twice(detail: &str, step: i64) -> u64 {
        Self::insert(
            |t| (t.id, t.detail, t.done),
            Self::select(|t| (t.id + step, detail, t.done)),
        )
    }

    fn trim(after: i64) -> u64 {
        Self::delete().filter(|t| t.id > after)
    }

    fn is_set(id: i64) -> bool {
        exists(Self::select(|t| 1).filter(|t| t.id == id))
    }

    fn upsert(row: &Todo) -> u64 {
        Self::insert(row)
            .on_conflict(|t| t.id)
            .do_update(|t, excluded| t.detail = excluded.detail)
            .filter(|t, excluded| t.detail != excluded.detail)
    }
}

#[derive(pg::Table)]
#[table("todos")]
pub struct Sets {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub done: bool,
}

#[pg::queries]
impl Sets {
    fn moved(id: i64) -> Vec<Self> {
        let gone = with(Self::delete().filter(|t| t.id == id).returning());
        gone.select()
    }

    fn clear(id: i64) -> Vec<i64> {
        CLEAR
    }

    fn unique() -> Vec<bool> {
        Self::select_distinct(|t| t.done)
    }

    fn latest() -> Vec<Message> {
        let found = with(
            Self::select_distinct_on(
                |t| t.done,
                |t| Message {
                    id: t.id,
                    text: t.detail,
                },
            )
            .order_by(|t| (t.done, t.id.desc())),
        );
        found.select()
    }

    fn union(id: i64) -> Vec<i64> {
        let found = with(Self::select().filter(|t| t.id == id));
        found
            .select(|t| t.id)
            .union(Self::select(|t| t.id).filter(|t| t.done))
            .order_by(|t| t.id)
    }

    fn groups() -> Vec<(bool, i64)> {
        Self::select(|t| (t.done, count()))
            .group_by(|t| t.done)
            .having(|t| count() > 0)
            .order_by(|t| t.done)
    }

    fn window() -> Vec<(i64, i64)> {
        Self::select(|t| (t.id, row_number().over(partition_by(t.done).order_by(t.id))))
            .order_by(|t| t.id)
    }

    fn locked(id: i64) -> Option<Row<Self>> {
        Self::select().filter(|t| t.id == id).for_share().nowait()
    }

    fn said(detail: &str) -> Vec<(i64, String)> {
        Self::select(|t| (t.id, detail)).order_by(|t| t.id)
    }
}

struct Jobs;

#[dope_fiber::service]
impl Jobs {
    async fn serve(&mut self, db: pg::Database<Job>) -> Result<(), pg::Error> {
        use pg::value::Refused;
        use std::time::Duration;
        let ids = (1..=10_000).collect::<Vec<_>>();
        assert_eq!(Job::load(&ids, &ids).run(db).await?, 10_000);
        assert_eq!(Job::defer(&[3], &[4]).run(db).await?, 1);
        let uneven = |wanted, found| Err(pg::Error::Send(Refused::Uneven { wanted, found }));
        let two = &[-1, -2];
        assert_eq!(Job::load(two, &[10]).run(db).await, uneven(2, 1));
        assert_eq!(Job::lend(two, &[10]).run(db).await, uneven(2, 1));
        assert_eq!(Job::both(two, &[10], &[-3]).run(db).await, uneven(2, 1));
        assert_eq!(Job::both(&[-1], &[10], two).run(db).await, uneven(1, 2));
        assert_eq!(Job::pair().run(db).await?, Some(1));
        let tx = db.begin().await?;
        assert_eq!(Job::take().run(&tx).await?, Some(1));
        let beside = Job::take().run(db).timeout(Duration::from_secs(5));
        assert_eq!(beside.await?, Some(2));
        tx.rollback().await
    }
}

#[pg::catalog(Todo, Sets, Sample)]
struct Db;

struct All;

#[dope_fiber::service]
impl All {
    async fn serve(&mut self, db: pg::Database<Db>) -> Result<(), pg::Error> {
        let sample = Sample {
            id: 7,
            small: i16::MIN,
            number: i32::MAX,
            wide: i64::MIN,
            real: 1.25,
            double: -1.0,
            flag: true,
        };
        let extra = Extra {
            label: "안녕".into(),
            data: vec![0, 255],
            day: pg::Date(123),
            time: pg::Timestamp(999),
            stamp: pg::Timestamptz(-321),
            list: vec![Some(3), None],
        };
        assert_eq!(Sample::save(&sample, &extra).run(db).await?, 1);
        assert_eq!(Sample::data().run(db).await?, extra.data);
        let (doc, docs) = Sample::docs().run(db).await?;
        let docs = docs.iter().map(|doc| doc.as_ref().map(AsRef::as_ref));
        assert_eq!(doc.as_ref(), b"{}");
        assert!(docs.eq([Some(&b"[1]"[..]), None]));
        assert_eq!(Sample::parts().run(db).await?, (sample, extra));
        let mut todo = Todo {
            id: 1,
            detail: "alpha".into(),
            done: false,
        };
        assert_eq!(Todo::insert(&todo).run(db).await?, 1);
        assert_eq!(Todo::find(1).run(db).await?.detail, "alpha");
        assert_eq!(
            Todo::named("alpha").run(db).await?.next().expect("one")?.id,
            1
        );
        todo.detail = "beta".into();
        assert_eq!(Todo::upsert(&todo).run(db).await?, 1);
        assert_eq!(Todo::raw(1).run(db).await?.0.detail, "beta");
        Todo::update(1, "gamma", true).run(db).await?;
        assert_eq!(
            Todo::message(1).run(db).await?,
            Message {
                id: 1,
                text: "gamma".into()
            }
        );
        let tx = db.begin().await?;
        assert!(Sets::locked(1).run(&tx).await?.expect("locked").0.done);
        assert!(Sets::locked(2).run(&tx).await?.is_none());
        tx.commit().await?;
        todo.id = 2;
        assert_eq!(Todo::insert(&todo).run(db).await?, 1);
        assert_eq!(Todo::count().run(db).await?, 2);
        for (done, detail, after, ids) in [
            (None, None, 0, vec![1, 2]),
            (Some(true), None, 0, vec![1]),
            (None, Some("beta"), 0, vec![2]),
            (Some(true), Some("beta"), 0, vec![]),
            (None, None, 1, vec![2]),
        ] {
            let q = Search {
                done,
                detail: detail.map(Into::into),
                after,
            };
            assert_eq!(Todo::search(&q).run(db).await?, ids);
            let same = |id| (id, done.map(|_| true));
            let wanted = if done.is_some() { vec![1] } else { vec![1, 2] };
            assert_eq!(
                Todo::same(&q).run(db).await?,
                wanted.into_iter().map(same).collect::<Vec<_>>()
            );
        }
        assert_eq!(Todo::rows().run(db).await?.len(), 2);
        assert_eq!(Todo::all().run(db).await?.len(), 2);
        assert_eq!(Sets::groups().run(db).await?, [(false, 1), (true, 1)]);
        assert_eq!(Sets::union(2).run(db).await?, [1, 2]);
        assert_eq!(Todo::finish(2, true).run(db).await?, 1);
        let absent = Todo::update(3, "absent", true).run(db).await;
        assert_eq!(absent, Err(pg::Error::Missing));
        assert_eq!(Todo::finish(3, true).run(db).await?, 0);
        assert_eq!(Todo::twice("copy", 10).run(db).await?, 2);
        assert_eq!(Todo::find(12).run(db).await?.detail, "copy");
        assert_eq!(Sets::said("ü").run(db).await?[3], (12, "ü".into()));
        assert_eq!(Todo::trim(10).run(db).await?, 2);
        assert_eq!(Sets::window().run(db).await?, [(1, 1), (2, 2)]);
        assert_eq!(Sets::unique().run(db).await?, [true]);
        assert_eq!(
            Sets::latest().run(db).await?,
            [Message {
                id: 2,
                text: "beta".into()
            }]
        );
        assert_eq!(Sets::moved(1).run(db).await?[0].detail, "gamma");
        assert!(!Todo::is_set(1).run(db).await?);
        assert_eq!(Sets::clear(2).run(db).await?, [2]);
        Ok(())
    }
}

#[test]
fn answers() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE jobs(id bigint PRIMARY KEY,due bigint,done boolean DEFAULT false);
         CREATE TABLE todos(id bigint PRIMARY KEY,description text,done boolean);
         CREATE TABLE samples(id bigint PRIMARY KEY,small smallint,number int,wide bigint,
            real real,double double precision,flag boolean,label text,data bytea,day date,
            time timestamp,stamp timestamptz,list int[])",
    )?;
    let config = server.config();
    config.run(Jobs).expect("worker")?;
    config.run(All).expect("worker")?;
    Ok(())
}

#[test]
fn sql() {
    assert_eq!(
        sets::Unique::SQL,
        r#"SELECT DISTINCT q0."done" FROM "todos" AS q0"#
    );
    assert_eq!(
        job::Defer::SQL,
        r#"UPDATE "jobs" AS q0 SET "due" = input.f1 FROM UNNEST($1,$2) AS input(f0,f1) WHERE q0."id" = input.f0"#
    );
    assert_eq!(
        job::Pair::SQL,
        r#"SELECT q0."id" FROM "jobs" AS q0 WHERE (q0."id",q0."due") = (SELECT q1."id",q1."due" FROM "jobs" AS q1 ORDER BY q1."id" LIMIT 1)"#
    );
    assert_eq!(
        job::Load::SQL,
        r#"INSERT INTO "jobs" AS q0 ("id","due") SELECT * FROM UNNEST($1,$2)"#
    );
    assert_eq!(
        job::Take::SQL,
        r#"UPDATE "jobs" AS q0 SET "done" = true WHERE q0."id" = (SELECT q1."id" FROM "jobs" AS q1 WHERE (NOT q1."done") ORDER BY q1."due" LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING q0."id""#
    );
    assert_eq!(
        sets::Latest::SQL,
        r#"WITH "found"(f0,f1) AS (SELECT DISTINCT ON (q0."done") q0."id",q0."description" FROM "todos" AS q0 ORDER BY q0."done",q0."id" DESC) SELECT q0.f0,q0.f1 FROM "found" AS q0"#
    );
    assert_eq!(
        todo::Named::SQL,
        r#"SELECT q0."id",q0."description",q0."done" FROM "todos" AS q0 WHERE q0."description" = $1"#
    );
    assert_eq!(
        todo::Finish::SQL,
        r#"UPDATE "todos" AS q0 SET "done" = $1 WHERE q0."id" = $2"#
    );
    assert_eq!(
        todo::Update::SQL,
        r#"UPDATE "todos" AS q0 SET "description" = $1,"done" = $2 WHERE q0."id" = $3"#
    );
    assert_eq!(
        sets::Moved::SQL,
        r#"WITH "gone" AS (DELETE FROM "todos" AS q0 WHERE q0."id" = $1 RETURNING q0."id",q0."description",q0."done") SELECT q0."id",q0."description",q0."done" FROM "gone" AS q0"#
    );
    assert_eq!(
        sets::Union::SQL,
        r#"WITH "found" AS (SELECT q0."id",q0."description",q0."done" FROM "todos" AS q0 WHERE q0."id" = $1) SELECT q0."id" FROM "found" AS q0 UNION SELECT q0."id" FROM "todos" AS q0 WHERE q0."done" ORDER BY 1"#
    );
    assert_eq!(
        sets::Groups::SQL,
        r#"SELECT q0."done",COUNT(*) FROM "todos" AS q0 GROUP BY q0."done" HAVING COUNT(*) > 0::int8 ORDER BY q0."done""#
    );
    assert_eq!(
        sets::Window::SQL,
        r#"SELECT q0."id",ROW_NUMBER() OVER (PARTITION BY q0."done" ORDER BY q0."id") FROM "todos" AS q0 ORDER BY q0."id""#
    );
    assert_eq!(
        sets::Locked::SQL,
        r#"SELECT q0."id",q0."description",q0."done" FROM "todos" AS q0 WHERE q0."id" = $1 FOR SHARE NOWAIT"#
    );
    assert_eq!(
        todo::Upsert::SQL,
        r#"INSERT INTO "todos" AS q0 ("id","description","done") VALUES ($1,$2,$3) ON CONFLICT ("id") DO UPDATE SET "description" = EXCLUDED."description" WHERE q0."description" <> EXCLUDED."description""#
    );
    assert_eq!(
        todo::IsSet::SQL,
        r#"SELECT EXISTS (SELECT 1 FROM "todos" AS q0 WHERE q0."id" = $1)"#
    );
}
