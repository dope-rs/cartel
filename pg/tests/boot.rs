pub mod common;

use dope::timer;
use std::marker;

#[derive(pg::Table)]
#[table("tasks")]
pub struct Task {
    pub id: i64,
    pub title: String,
}

#[pg::queries]
impl Task {
    fn find(id: i64) -> Option<Task> {
        Self::select().filter(|task| task.id == id)
    }

    fn named() -> Vec<String> {
        "SELECT titel FROM tasks"
    }

    fn longest() -> Vec<(i64, i64)> {
        "SELECT id FROM tasks ORDER BY length(title) DESC"
    }

    fn sizes() -> Vec<i64> {
        "SELECT length(title) FROM tasks"
    }
}

#[derive(pg::Table)]
#[table("totals")]
pub struct Total {
    pub id: i64,
}

// PostgreSQL has a charge() of its own, "char" >= "char"
#[pg::queries]
impl Total {
    fn charge(id: i64) -> i64 {
        "SELECT charge($1)"
    }

    #[read]
    fn known(id: i64) -> i64 {
        "SELECT charge($1)"
    }

    #[write]
    fn paid(id: i64) -> i64 {
        "SELECT charge($1)"
    }

    fn is_known() -> bool {
        "SELECT pg_catalog.charge('b', 'a') AND lower('A') = 'a'"
    }

    fn wide() -> String {
        "SELECT concat(1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1)"
    }

    fn into() -> u64 {
        "INSERT INTO totals VALUES (1, 2)"
    }

    fn all() -> Vec<i64> {
        "SELECT id FROM totals"
    }
}

#[pg::catalog(Task, Total)]
struct Both;

struct Nothing<S>(marker::PhantomData<S>);

#[dope_fiber::service]
impl<S: pg::Catalog> Nothing<S> {
    async fn serve(&mut self, db: pg::Database<S>) {
        let _ = db;
    }
}

const TABLE: &str = "CREATE TABLE tasks (id bigint PRIMARY KEY, title text NOT NULL)";

#[test]
fn every() -> Result<(), common::Error> {
    use dope_fiber::resource::Error;
    use pg::Query as _;
    let server = common::Cluster::start(&format!(
        "{TABLE}; CREATE VIEW totals AS SELECT id, count(*) FROM tasks GROUP BY id;
         CREATE FUNCTION charge(n bigint) RETURNS bigint LANGUAGE sql AS 'SELECT n'"
    ))?;
    let end = server.config().run(Nothing::<Both>(marker::PhantomData));
    let Err(Error::Judged(cause)) = end else {
        panic!("a program that does not fit has started")
    };
    let wide = total::Wide::SQL;
    assert_eq!(
        cause.to_string(),
        format!(
            "the program does not fit its database in 6 places
Task.named: 42703: column \"titel\" does not exist, Perhaps you meant to reference the column \"tasks.title\".
    SELECT titel FROM tasks
Task.longest: needs 2 columns, its text gives 1
    SELECT id FROM tasks ORDER BY length(title) DESC
Task.sizes: column 1 is integer, the program declares bigint
    SELECT length(title) FROM tasks
Total.charge: calls public.charge(), a function of this database that may write: `#[write]` above the query if it does, `#[read]` if it only reads, `pg_catalog.charge()` if PostgreSQL's own is meant
    SELECT charge($1)
Total.wide: 54023: cannot pass more than 100 arguments to a function
    {wide}
Total.into: 55000: cannot insert into view \"totals\", To enable inserting into the view, provide an INSTEAD OF INSERT trigger or an unconditional ON INSERT DO INSTEAD rule.
    INSERT INTO totals VALUES (1, 2)"
        )
    );
    Ok(())
}

struct Ask;

#[dope_fiber::service]
impl Ask {
    async fn serve(&mut self, db: pg::Database<Task>) -> Result<Option<Task>, pg::Error> {
        for _ in 0..500 {
            match Task::find(1).run(db).await {
                Err(error) if error.is_unavailable() => {}
                end => {
                    let error = Task::named().run(db).await.err().expect("refused");
                    assert!(!error.is_unavailable(), "{error}");
                    assert!(error.to_string().contains("titel"), "{error}");
                    return end;
                }
            }
            dope_fiber::time::sleep(timer::Span::ms(20)).await;
        }
        panic!("the server never came")
    }
}

#[test]
fn later() -> Result<(), common::Error> {
    use std::{
        thread::{sleep, spawn},
        time::Duration,
    };
    let mut server = common::Cluster::start(TABLE)?;
    let port = server.port;
    server.stop()?;
    let start = std::time::Instant::now();
    let work = spawn(move || {
        common::Cluster::at(port, "")
            .run(Ask)
            .map(|end| end.map(|task| task.is_none()))
    });
    sleep(Duration::from_millis(300));
    server.run()?;
    let end = work
        .join()
        .expect("worker")
        .expect("started without a server");
    assert_eq!(end, Ok(true));
    assert!(timer::Span::from(start.elapsed()) < timer::Span::ms(20_000));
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

const REASONS: [&str; 2] = [
    "Mark.insert is refused, 42883: function mark(integer) does not exist: SELECT mark($1)",
    "Mark.insert column 1 is bigint, the program declares integer",
];

struct Alone<'a>(&'a common::Cluster);

#[dope_fiber::service]
impl Alone<'_> {
    async fn serve(&mut self, db: pg::Database<Mark>) -> Result<(), common::Error> {
        const BACK: &str = "DROP FUNCTION IF EXISTS mark(int);
            CREATE FUNCTION mark(n int) RETURNS int LANGUAGE sql AS 'SELECT n'";
        const KILL: &str = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()";
        assert_eq!(Mark::insert(1).run(db).await?, 1);
        for (ddl, reason) in [
            ("DROP FUNCTION mark(int)", REASONS[0]),
            (BACK, ""),
            (
                "DROP FUNCTION mark(int); CREATE FUNCTION mark(n int) RETURNS bigint LANGUAGE sql AS 'SELECT n::bigint'",
                REASONS[1],
            ),
            (BACK, ""),
        ] {
            self.0.sql(&format!("{ddl}; {KILL}"))?;
            dope_fiber::time::sleep(timer::Span::ms(50)).await;
            for n in 1..4 {
                assert_eq!(Mark::total().run(db).await?, 0, "{ddl}");
                match Mark::insert(n).run(db).await {
                    Ok(got) => assert_eq!((got, reason), (n, "")),
                    Err(error) => {
                        assert_eq!(error.to_string(), reason);
                        assert!(!error.is_unavailable());
                    }
                }
            }
        }
        Ok(())
    }
}

#[test]
fn alone() -> Result<(), common::Error> {
    use crate::common::Told;
    use dope::native::Engine;
    use dope_fiber::Service as _;
    let server = common::Cluster::start(
        "CREATE TABLE marks(id int PRIMARY KEY);
         CREATE FUNCTION mark(n int) RETURNS int LANGUAGE sql AS 'SELECT n'",
    )?;
    let service = Alone(&server);
    service
        .run::<Engine, Told, 8>(&server.config())
        .expect("worker")?;
    let mut told = Told::take();
    told.retain(|line| REASONS.iter().any(|reason| line.ends_with(reason)));
    assert_eq!(told.len(), REASONS.len(), "{told:?}");
    for (line, reason) in told.iter().zip(REASONS) {
        assert_eq!(*line, format!("127.0.0.1:{}: {reason}", server.port));
    }
    Ok(())
}

#[derive(pg::Table)]
#[table("jobs")]
pub struct Job {
    pub id: i64,
}

#[pg::queries]
impl Job {
    fn all() -> Vec<i64> {
        "SELECT id FROM jobs"
    }

    fn add(id: i64) {
        "INSERT INTO jobs VALUES ($1)"
    }
}

#[derive(pg::Table)]
#[table("rooms")]
pub struct Room {
    pub id: i64,
}

#[pg::queries]
impl Room {
    fn all() -> Vec<i64> {
        "SELECT id FROM rooms"
    }
}

#[pg::catalog(Job, Room)]
struct Held;

struct Lock(Option<common::Session>);

#[dope_fiber::service]
impl Lock {
    async fn serve(&mut self, db: pg::Database<Held>) -> Result<timer::Span, pg::Error> {
        assert_eq!(Room::all().run(db).await?, [1]);
        for _ in 0..3 {
            let jobs = Job::all().run(db).into_owned();
            let rooms = Room::all().run(db).into_owned();
            let (jobs, rooms) = (jobs, rooms).join().await;
            let Err(held @ pg::Error::Statement { .. }) = &jobs else {
                panic!("{jobs:?} of a table that is locked")
            };
            assert!(held.is_unavailable(), "{held}");
            assert!(held.to_string().contains("55P03"), "{held}");
            assert_eq!(rooms?, [1]);
            dope_fiber::time::sleep(timer::Span::ms(400)).await;
        }
        self.0 = None;
        let free = std::time::Instant::now();
        loop {
            match Job::all().run(db).await {
                Err(error) if error.is_unavailable() => {}
                end => {
                    assert_eq!(end?, [0; 0]);
                    return Job::add(1).run(db).await.map(|()| free.elapsed().into());
                }
            }
            dope_fiber::time::sleep(timer::Span::ms(50)).await;
        }
    }
}

#[test]
fn locked() -> Result<(), common::Error> {
    let server = common::Cluster::start(
        "CREATE TABLE jobs (id bigint PRIMARY KEY);
         CREATE TABLE rooms (id bigint PRIMARY KEY);
         INSERT INTO rooms VALUES (1)",
    )?;
    let mut admin = common::Session::open(&server)?;
    admin.ask("BEGIN; LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")?;
    let start = std::time::Instant::now();
    let took = server
        .config()
        .run(Lock(Some(admin)))
        .expect("a lock ends no start")?;
    assert!(took < timer::Span::ms(3_000), "back after {took:?}");
    assert!(timer::Span::from(start.elapsed()) < timer::Span::ms(12_000));
    Ok(())
}

#[test]
fn deaf() {
    use pg::defaults::BOOT;
    use std::net::TcpListener;
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("port");
    let port = listener.local_addr().expect("address").port();
    let start = std::time::Instant::now();
    common::Cluster::at(port, "")
        .run(Nothing::<Task>(marker::PhantomData))
        .expect("started");
    let took = timer::Span::from(start.elapsed()).get();
    let least = BOOT.get() - 1_000;
    assert!((least..least + 5_000).contains(&took), "{took} ms");
}
