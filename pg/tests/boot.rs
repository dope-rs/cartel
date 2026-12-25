//! a start looks at the server first: whether the program fits its database

pub mod common;

use dope::native;
use dope_fiber::resource;
use pg::config;
use std::{marker, net};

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

impl<S: pg::Catalog> Nothing<S> {
    fn start(config: &pg::Config) -> Result<(), resource::Error<config::Error>> {
        use dope_fiber::Service as _;
        use dope_manifold::log::Stderr;
        Self(marker::PhantomData).run::<native::Engine, Stderr, 1>(config)
    }
}

#[dope_fiber::service]
impl<S: pg::Catalog> Nothing<S> {
    async fn serve(&mut self, db: pg::Database<S>) {
        let _ = db;
    }
}

const TABLE: &str = "CREATE TABLE tasks (id bigint PRIMARY KEY, title text NOT NULL)";

#[test]
fn every() -> Result<(), common::Error> {
    use pg::Query as _;
    let server = common::Cluster::start(&format!(
        "{TABLE}; CREATE VIEW totals AS SELECT id, count(*) FROM tasks GROUP BY id;
         CREATE FUNCTION charge(n bigint) RETURNS bigint LANGUAGE sql AS 'SELECT n'"
    ))?;
    let end = Nothing::<Both>::start(&server.config());
    let Err(resource::Error::Judged(cause)) = end else {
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

    fn first() -> i64 {
        "SELECT min(id) FROM jobs"
    }

    fn last() -> i64 {
        "SELECT max(id) FROM jobs"
    }

    fn count() -> i64 {
        "SELECT count(*) FROM jobs"
    }

    fn sum() -> i64 {
        "SELECT sum(id)::bigint FROM jobs"
    }

    fn clear() -> u64 {
        "DELETE FROM jobs"
    }
}

/// a table that is locked is waited for no longer than a second
#[test]
fn held() -> Result<(), common::Error> {
    use crate::common::Session;
    use dope_fiber::Service as _;
    use dope_test::Told;
    let server = common::Cluster::start("CREATE TABLE jobs (id bigint)")?;
    let mut admin = Session::open(&server)?;
    admin.ask("BEGIN; LOCK TABLE jobs")?;
    let nothing = Nothing::<Job>(marker::PhantomData);
    nothing
        .run::<native::Engine, Told, 8>(&server.config())
        .expect("started");
    // the first waits its second, the others hardly at all
    let told = Told::said();
    assert_eq!(told.len(), 6, "{told:?}");
    for line in told {
        assert!(line.contains(" is refused, 55P03: "), "{line}");
        assert!(line.ends_with("could not be judged now, the next login does it"));
    }
    Ok(())
}

/// a server that has no place yet is waited for, one that knows us not ends the start
#[test]
fn denied() -> Result<(), common::Error> {
    use std::io::{Read as _, Write as _};
    for (code, is_due) in [
        ("57P01", true),
        ("57P02", true),
        ("57P03", true),
        ("53300", true),
        ("28P01", false),
        ("3D000", false),
    ] {
        let listener = net::TcpListener::bind(("127.0.0.1", 0))?;
        let port = listener.local_addr()?.port();
        use std::thread::spawn;
        spawn(move || {
            for mut guest in listener.incoming().flatten() {
                let body = format!("SFATAL\0VFATAL\0C{code}\0Mno\0RInitPostgres\0\0");
                use crate::common::Peer;
                let mut hello = [0; 256];
                // who has gone before he heard it needs no answer
                let _ = guest.read(&mut hello);
                let _ = guest.write_all(&Peer::frame(b'E', body.as_bytes()));
            }
        });
        let config = common::Cluster::at(port, "?sslmode=disable");
        let start = Nothing::<Task>::start(&config);
        assert_eq!(start.is_ok(), is_due, "{code}");
    }
    Ok(())
}

/// a server that says nothing holds a start up for five seconds
#[test]
fn deaf() {
    use dope::timer::Span;
    use pg::defaults::BOOT;
    use std::time::Instant;
    let listener = net::TcpListener::bind(("127.0.0.1", 0)).expect("port");
    let port = listener.local_addr().expect("address").port();
    let start = Instant::now();
    let config = common::Cluster::at(port, "");
    Nothing::<Task>::start(&config).expect("started");
    let took = Span::from(start.elapsed()).get();
    let least = BOOT.get() - 1_000;
    assert!((least..least + 5_000).contains(&took), "{took} ms");
}
