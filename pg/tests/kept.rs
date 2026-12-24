pub mod common;

#[derive(pg::Table)]
#[table("jobs")]
pub struct Job {
    pub id: i64,
    pub room: i32,
    pub seat: i32,
    pub note: Option<String>,
    pub body: String,
    pub done: i32,
}

#[pg::queries]
impl Job {
    fn one(room: i32) -> i64 {
        Self::update(|j| j.done = 1)
            .filter(|j| j.room == room)
            .returning(|j| j.id)
    }

    fn first(room: i32) -> Option<i64> {
        "UPDATE jobs SET done = 1 WHERE room = $1 RETURNING id"
    }

    fn row(room: i32) -> Option<Row<Job>> {
        Self::update(|j| j.done = 1)
            .filter(|j| j.room == room)
            .returning()
    }

    fn gone(room: i32) -> Option<i64> {
        Self::delete()
            .filter(|j| j.room == room)
            .returning(|j| j.id)
    }

    fn copy(room: i32) -> i64 {
        "INSERT INTO jobs SELECT id + 100, room, seat + 100, NULL, body, 1 FROM jobs WHERE room = $1 RETURNING id"
    }

    #[write]
    fn mark(room: i32) -> i64 {
        "SELECT mark(id) FROM jobs WHERE room = $1"
    }

    fn note(id: i64) -> String {
        "UPDATE jobs SET done = 1 WHERE id = $1 RETURNING note"
    }

    fn notes() -> Vec<String> {
        "UPDATE jobs SET done = 1 RETURNING note"
    }

    fn lent() -> Rows<String> {
        "UPDATE jobs SET done = 1 RETURNING note"
    }

    fn list(id: i64) -> Vec<Vec<i32>> {
        "UPDATE jobs SET done = 1 WHERE id = $1 RETURNING ARRAY[1, NULL, 3]"
    }

    fn chain(id: i64) {
        "WITH a AS (INSERT INTO logs VALUES (1)) UPDATE jobs SET done = 1 WHERE id = $1"
    }

    fn late(id: i64) -> i64 {
        "UPDATE jobs SET note = 'one', done = 1 WHERE id = $1 RETURNING id"
    }

    fn long() -> Vec<String> {
        Self::update(|j| j.done = 1).returning(|j| j.body)
    }

    fn key(id: i64) -> i64 {
        Self::update(|j| j.done = 1)
            .filter(|j| j.id == id)
            .returning(|j| j.id)
    }

    fn pair(room: i32, seat: i32) -> Option<Job> {
        "UPDATE jobs SET done = 1 WHERE seat = $2 AND room = $1 RETURNING *"
    }

    fn add(id: i64, body: &str) -> i64 {
        "INSERT INTO jobs VALUES ($1, 9, 9, NULL, $2, 1) RETURNING id"
    }
}

#[derive(pg::Table)]
#[table("jobs")]
pub struct Act {
    pub id: i64,
}

#[pg::queries]
impl Act {
    fn both() -> i64 {
        "INSERT INTO jobs VALUES (unnest(ARRAY[11, 12]), 9, unnest(ARRAY[11, 12]), NULL, 'x', 1) RETURNING id"
    }

    fn pairs() -> Option<i64> {
        "INSERT INTO jobs VALUES (pair(), nextval('seats'), 1, NULL, 'x', 1) RETURNING id"
    }

    fn quiet(id: i64) {
        "UPDATE jobs SET done = 1 WHERE id = $1 AND tried(id)"
    }

    fn gate(id: i64) -> i64 {
        "UPDATE jobs SET done = 1 WHERE id = $1 AND tried(id) RETURNING id"
    }

    fn once(id: i64) {
        "INSERT INTO jobs SELECT $1, 9, 9, NULL, 'x', 1 WHERE tried(1)"
    }

    fn told(id: i64) {
        "UPDATE jobs SET done = 1 WHERE id = $1 AND setval('seats', 77) = 0"
    }
}

#[derive(pg::Table)]
#[table("logs")]
pub struct Trail {
    pub n: i32,
}

#[pg::queries]
impl Trail {
    fn count() -> i64 {
        Self::select(|t| count())
    }

    fn jobs() -> i64 {
        "SELECT count(*) FROM jobs"
    }

    fn done() -> Vec<i64> {
        "SELECT id FROM jobs WHERE done > 0 ORDER BY id"
    }

    fn clear() -> u64 {
        "UPDATE jobs SET done = 0"
    }

    fn bare() {
        "DROP INDEX places"
    }

    fn same() -> u64 {
        "UPDATE jobs SET room = 7, seat = 1 WHERE id = 2"
    }
}

#[pg::catalog(Job, Act, Trail)]
struct All;

struct Kept;

impl Kept {
    #[dope_fiber::fiber]
    async fn fresh(db: pg::Database<All>, what: &str) -> Result<(), pg::Error> {
        assert_eq!(Trail::done().run(db).await?, [0; 0], "{what}");
        assert_eq!(Trail::jobs().run(db).await?, 4, "{what}");
        assert_eq!(Trail::count().run(db).await?, 0, "{what}");
        Ok(())
    }
}

#[dope_fiber::service]
impl Kept {
    async fn serve(&mut self, db: pg::Database<All>) -> Result<(), pg::Error> {
        use pg::value::Cause;
        let null = |column| pg::Error::Value {
            column,
            cause: Cause::Null,
        };
        assert_eq!(Job::one(7).run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "one").await?;
        assert_eq!(Job::first(7).run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "first").await?;
        assert!(matches!(Job::row(7).run(db).await, Err(pg::Error::Many)));
        Self::fresh(db, "row").await?;
        assert_eq!(Job::gone(7).run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "gone").await?;
        assert_eq!(Job::copy(7).run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "copy").await?;
        assert_eq!(Job::mark(7).run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "mark").await?;
        assert_eq!(Act::both().run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "both").await?;
        assert_eq!(Act::pairs().run(db).await, Err(pg::Error::Many));
        Self::fresh(db, "pairs").await?;
        assert_eq!(Act::quiet(1).run(db).await, Err(pg::Error::Missing));
        Self::fresh(db, "quiet").await?;
        assert_eq!(Act::gate(1).run(db).await, Err(pg::Error::Missing));
        Self::fresh(db, "gate").await?;
        assert_eq!(Act::once(10).run(db).await, Err(pg::Error::Missing));
        Self::fresh(db, "once").await?;
        assert_eq!(Act::told(1).run(db).await, Err(pg::Error::Missing));
        Self::fresh(db, "told").await?;
        assert_eq!(Job::note(3).run(db).await, Err(null(1)));
        Self::fresh(db, "note").await?;
        assert_eq!(Job::notes().run(db).await, Err(null(1)));
        Self::fresh(db, "notes").await?;
        assert!(Job::lent().run(db).await.is_err());
        Self::fresh(db, "lent").await?;
        assert!(Job::list(3).run(db).await.is_err());
        Self::fresh(db, "list").await?;
        assert_eq!(Job::chain(99).run(db).await, Err(pg::Error::Missing));
        Self::fresh(db, "chain").await?;
        let late = Job::late(2).run(db).await;
        assert!(late.is_err_and(|error| error.is_unique_violation()));
        Self::fresh(db, "late").await?;

        let long = Job::long().run(db).await?;
        assert_eq!(long.iter().map(String::len).sum::<usize>(), 400_000);
        assert_eq!(Trail::done().run(db).await?, [1, 2, 3, 4]);
        assert_eq!(Trail::clear().run(db).await?, 4);
        assert_eq!(Job::one(8).run(db).await?, 3);
        assert_eq!(Job::first(5).run(db).await?, None);
        assert_eq!(Job::note(1).run(db).await?, "one");
        assert_eq!(Trail::done().run(db).await?, [1, 3]);
        assert_eq!(Job::key(2).run(db).await?, 2);
        assert_eq!(Job::pair(9, 1).run(db).await?.map(|job| job.id), Some(4));
        assert_eq!(Job::add(5, "new").run(db).await?, 5);
        assert_eq!(Trail::done().run(db).await?, [1, 2, 3, 4, 5]);

        assert_eq!(Trail::clear().run(db).await?, 5);
        let tx = db.begin().await?;
        assert_eq!(Job::one(7).run(&tx).await, Err(pg::Error::Many));
        assert_eq!(Trail::done().run(&tx).await?, [1, 2]);
        tx.rollback().await?;
        assert_eq!(Trail::done().run(db).await?, [0; 0]);

        Trail::bare().run(db).await?;
        assert_eq!(Trail::same().run(db).await?, 1);
        let two = Job::pair(7, 1).run(db).await.err();
        let unknown = pg::Error::Unknown {
            name: "Job.pair",
            why: Some(pg::Fault::Many),
        };
        assert_eq!(two, Some(unknown), "its key went after the login");
        assert_eq!(Trail::done().run(db).await?, [1, 2]);
        Ok(())
    }
}

#[test]
fn kept() -> Result<(), common::Error> {
    use dope::native::Engine;
    use dope_fiber::Service as _;
    let server = common::Cluster::start(
        "CREATE TABLE logs (n int);
         CREATE TABLE jobs (
             id bigint PRIMARY KEY, room int NOT NULL, seat int NOT NULL,
             note text UNIQUE DEFERRABLE INITIALLY DEFERRED,
             body text NOT NULL, done int NOT NULL);
         CREATE UNIQUE INDEX places ON jobs (seat, room);
         CREATE SEQUENCE seats START 100;
         INSERT INTO jobs VALUES
             (1, 7, 1, 'one', repeat('x', 100000), 0), (2, 7, 2, 'two', repeat('x', 100000), 0),
             (3, 8, 1, NULL, repeat('x', 100000), 0), (4, 9, 1, '', repeat('x', 100000), 0);
         CREATE FUNCTION mark(n bigint) RETURNS bigint LANGUAGE sql AS
             'UPDATE jobs SET done = 1 WHERE id = n RETURNING id';
         CREATE FUNCTION pair() RETURNS SETOF int IMMUTABLE LANGUAGE sql AS
             'SELECT 11 UNION ALL SELECT 12';
         CREATE FUNCTION tried(n bigint) RETURNS bool LANGUAGE sql AS
             'INSERT INTO logs VALUES (1); SELECT false'",
    )?;
    Kept.run::<Engine, (), 8>(&server.config())
        .expect("worker")?;
    Ok(())
}

#[derive(pg::Table)]
#[table("notes")]
pub struct Note {
    pub id: i32,
    pub text: String,
    pub count: i32,
}

#[pg::queries]
impl Note {
    fn touch() -> Vec<Note> {
        Self::update(|n| n.count = n.count + 1).returning(|n| n)
    }

    fn told() -> Vec<String> {
        "UPDATE notes SET count = count + 1 RETURNING upper(text)"
    }

    fn total() -> i64 {
        "SELECT sum(count) FROM notes"
    }
}

struct Long;

#[dope_fiber::service]
impl Long {
    async fn serve(&mut self, db: pg::Database<Note>) -> Result<(), pg::Error> {
        use dope_manifold::desk::Miss;
        const LONG: pg::Fault = pg::Fault::Miss(Miss::Long);
        let end = Note::told().run(db).await.err();
        assert_eq!(end, Some(pg::Error::Long));
        assert_eq!(Note::total().run(db).await?, 0, "told as undone, and kept");
        let end = Note::touch().run(db).await.err();
        let unknown = pg::Error::Unknown {
            name: "Note.touch",
            why: Some(LONG),
        };
        assert_eq!(end, Some(unknown));
        assert_eq!(Note::total().run(db).await?, 18_000, "undone");
        let mut tx = db.begin().await?;
        let end = Note::touch().run(&tx).await.err();
        assert_eq!(end, Some(pg::Error::Long));
        let point = tx.savepoint().await?;
        point.release().await?;
        tx.rollback().await?;
        assert_eq!(Note::total().run(db).await?, 18_000);
        Ok(())
    }
}

#[test]
fn long() -> Result<(), common::Error> {
    use std::num::NonZeroU32;
    let server = common::Cluster::start(
        "CREATE TABLE notes (id int PRIMARY KEY, text text NOT NULL, count int NOT NULL);
         INSERT INTO notes SELECT i, repeat('x', 1000), 0 FROM generate_series(1, 18000) i",
    )?;
    let mut config = server.config();
    config.max_connections = Some(NonZeroU32::MIN);
    config.run(Long).expect("worker")?;
    Ok(())
}

#[derive(pg::Table)]
pub struct Mark {
    pub id: i32,
}

#[pg::queries]
impl Mark {
    #[write]
    fn insert(id: i32) -> i32 {
        "SELECT mark($1)"
    }

    fn total() -> i64 {
        "SELECT count(*) FROM marks"
    }
}

struct Once;

#[dope_fiber::service]
impl Once {
    async fn serve(&mut self, db: pg::Database<Mark>) -> Result<i64, pg::Error> {
        let calls = [1, 2, 3, 4, 5, 6, 7, 8].map(|id| Mark::insert(id).run(db).into_owned());
        for (id, end) in (1..).zip(calls.join().await) {
            match end {
                Ok(got) => assert_eq!(got, id),
                Err(pg::Error::Database(report)) => {
                    assert_eq!((id, report.code()), (5, "22012"));
                }
                Err(error) => panic!("{error}"),
            }
        }
        Mark::total().run(db).await
    }
}

#[test]
fn once() -> Result<(), common::Error> {
    let server = common::Cluster::start(
        "CREATE TABLE marks(id int PRIMARY KEY);
         CREATE FUNCTION mark(n int) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO marks VALUES(n); PERFORM 1/(5-n); RETURN n; END $$",
    )?;
    assert_eq!(server.config().run(Once).expect("worker")?, 7);
    Ok(())
}
