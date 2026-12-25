pub mod common;

use dope::native;
use dope_fiber::Service as _;

#[derive(pg::Table)]
#[table("t")]
pub struct Good {
    pub id: i64,
}

#[pg::queries]
impl Good {
    fn key(id: i32) -> Option<i64> {
        "UPDATE t SET room = 1 WHERE id = $1 RETURNING id"
    }

    fn literal() -> i64 {
        "UPDATE t SET room = 1 WHERE 7 = id AND room > 3 RETURNING id"
    }

    fn mixed(room: i32) -> i64 {
        "UPDATE t SET room = $1 WHERE id = 1 RETURNING id"
    }

    fn pair(room: i32, seat: i32) -> Option<(i64, Option<String>)> {
        "DELETE FROM app.t AS x WHERE x.seat = $2 AND x.room = $1 RETURNING x.id, note"
    }

    fn odd(name: &str) -> Option<i64> {
        r#"DELETE FROM "t" WHERE "Odd ""name" = $1 RETURNING ID"#
    }

    fn short(name: &str) -> Option<i64> {
        "DELETE FROM t WHERE vc = $1 RETURNING id"
    }

    fn folded(code: &str) -> Option<i64> {
        "DELETE FROM t WHERE code = $1 RETURNING id"
    }

    fn parted(id: i32, day: i32) -> Option<i32> {
        "DELETE FROM parted WHERE id = $1 AND day = $2 RETURNING day"
    }

    fn add(id: i64) -> i64 {
        "INSERT INTO t (id, room, seat) VALUES ($1, 1, 2) RETURNING id"
    }

    fn all() -> Vec<(i64, i32)> {
        "UPDATE t SET room = 1 RETURNING id, room"
    }

    fn next() -> Option<i64> {
        "UPDATE t AS q0 SET part = 1 WHERE q0.id = (SELECT q1.id FROM t AS q1
         WHERE q1.part IS NULL ORDER BY q1.id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING q0.id"
    }

    fn both() -> Option<i64> {
        "DELETE FROM t AS q0 WHERE (q0.room,q0.seat) = (SELECT q1.room,q1.seat FROM t AS q1
         WHERE q1.part = 2 LIMIT 1) RETURNING q0.id"
    }

    fn list() -> Rows<(i64, Option<String>)> {
        "INSERT INTO t (id, room, seat) SELECT 1, 2, 3 RETURNING id, note"
    }

    fn count(id: i64) -> u64 {
        "UPDATE t SET room = 1 WHERE id = $1"
    }

    fn void(id: i64) {
        "UPDATE t SET room = 1 WHERE id = $1"
    }
}

#[derive(pg::Table)]
#[table("t")]
pub struct Open {
    pub id: i64,
}

#[pg::queries]
impl Open {
    fn room(room: i32) -> Option<i64> {
        "UPDATE t SET part = 1 WHERE room = $1 RETURNING id"
    }

    fn partial(low: &str) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE low = $1 RETURNING id"
    }

    fn lower(note: &str) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE note = $1 RETURNING id"
    }

    fn later(late: i32) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE late = $1 RETURNING id"
    }

    fn float(num: f64) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE num = $1 RETURNING id"
    }

    fn collate(ci: &str) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE ci = $1 RETURNING id"
    }

    fn half(id: i32) -> Option<i32> {
        "DELETE FROM parted WHERE id = $1 RETURNING day"
    }

    fn note(id: i64) -> Option<(i64, String)> {
        "UPDATE t SET seat = 1 WHERE id = $1 RETURNING id, note"
    }

    fn is_fresh(id: i64) -> bool {
        "INSERT INTO t (id, room, seat) VALUES ($1, 1, 3) RETURNING (xmax = 0)"
    }

    fn outer() -> Vec<i32> {
        "UPDATE t SET seat = 1 FROM a LEFT JOIN b ON b.id = a.id WHERE t.id = a.id RETURNING b.x"
    }

    fn each() -> Option<i64> {
        "UPDATE t AS q0 SET part = 1 WHERE q0.id = (SELECT q1.id FROM t AS q1
         WHERE q1.room = q0.room LIMIT 1) RETURNING q0.id"
    }

    fn many(id: i64) -> Option<i64> {
        "UPDATE t SET seat = 1 WHERE id > $1 RETURNING id"
    }

    fn tags(id: i64) -> Option<Vec<i32>> {
        "UPDATE t SET seat = 1 WHERE id = $1 RETURNING tags"
    }

    fn gone(id: i64) {
        "WITH x AS (DELETE FROM a WHERE a.id = $1) UPDATE t SET seat = 1 WHERE id = $1"
    }
}

#[derive(pg::Table)]
#[table("parent")]
pub struct Odd {
    pub id: i32,
}

#[pg::queries]
impl Odd {
    fn family(id: i32) -> Option<i32> {
        "DELETE FROM parent WHERE id = $1 RETURNING id"
    }

    fn view(id: i64) -> Option<i64> {
        "DELETE FROM v WHERE id = $1 RETURNING id"
    }

    fn ruled(id: i32) -> Option<i32> {
        "DELETE FROM ruled WHERE id = $1 RETURNING id"
    }
}

#[derive(pg::Table)]
#[table("seats")]
pub struct Seat {
    pub id: i64,
}

#[pg::queries]
impl Seat {
    fn take(id: i64) -> Option<i64> {
        "UPDATE seats SET taken = true WHERE id = $1 RETURNING id"
    }
}

#[derive(pg::Table)]
#[table("t")]
pub struct Call {
    pub id: i64,
}

#[pg::queries]
impl Call {
    fn known(id: i64) {
        "UPDATE t SET note = lower(now()::text) || gen_random_uuid()::text WHERE id = $1 AND nextval('s') > 0"
    }

    fn fresh() -> i64 {
        "INSERT INTO t (id, room, seat, note) VALUES (nextval('s'), 5, 5, lower(gen_random_uuid()::text)) RETURNING id"
    }

    fn row() -> i64 {
        "INSERT INTO t (id, room, seat) VALUES (one(1), wild(6), 6) RETURNING id"
    }

    fn upsert(id: i64) -> i64 {
        "INSERT INTO t (id, room, seat) VALUES ($1, wild(7), 7) ON CONFLICT (id) DO UPDATE SET seat = wild(8) RETURNING id"
    }

    fn maybe(id: i64) -> Option<i64> {
        "UPDATE t SET seat = wild(9) WHERE id = $1 RETURNING id"
    }

    fn count(id: i64) -> u64 {
        "UPDATE t SET seat = 9 WHERE id = $1 AND wild(1) = 1"
    }

    fn pure(id: i64) {
        "UPDATE t SET seat = one(9) WHERE id = $1 AND one(1) = 1"
    }

    fn inner(id: i64) -> Option<i64> {
        "UPDATE t SET seat = 9 WHERE id = $1 AND pg_try_advisory_xact_lock(id) RETURNING id"
    }

    fn set() -> i64 {
        "INSERT INTO t (id, room, seat) VALUES (generate_series(7, 8), 1, 2) RETURNING id"
    }

    fn own_set() -> Option<i64> {
        "INSERT INTO t (id, room, seat) VALUES (app.Two(), 1, 2) RETURNING id"
    }

    fn wild(id: i64) {
        "UPDATE t SET seat = 9 WHERE id = $1 AND wild(1) = 1"
    }

    fn wild_id(id: i64) -> i64 {
        "UPDATE t SET seat = 9 WHERE id = $1 AND \"wild\"(1) = 1 RETURNING id"
    }

    fn joined(id: i64) {
        "UPDATE t SET seat = 9 FROM a WHERE a.id = t.id AND t.id = $1 AND wild(a.id) = 1"
    }

    // PostgreSQL has a charge() of its own, "char" >= "char"
    fn charge(id: i64) {
        "UPDATE t SET seat = 9 WHERE id = $1 AND charge(id) = 1"
    }

    fn acts(id: i64) {
        "UPDATE t SET seat = 9 WHERE id = $1 AND setval('s', 5) = 5"
    }
}

#[pg::catalog(Good, Open, Odd, Call)]
struct All;

struct Proof;

#[dope_fiber::service]
impl Proof {
    async fn serve(&mut self, db: pg::Database<All>) -> Result<(), pg::Error> {
        assert_eq!(Good::key(1).run(db).await?, None);
        assert_eq!(Good::add(1).run(db).await?, 1);
        assert!(Open::is_fresh(2).run(db).await?);
        assert_eq!(Good::mixed(1).run(db).await?, 1);
        assert_eq!(Good::next().run(db).await?, Some(1));
        assert_eq!(Good::both().run(db).await?, None);
        assert_eq!(Open::note(1).run(db).await.ok(), None);
        assert_eq!(Open::room(1).run(db).await, Err(pg::Error::Many));
        Ok(())
    }
}

const TOLD_BY: &[(&str, &str)] = &[
    ("Open.room", "room is no unique key of t"),
    ("Open.partial", "low is no unique key of t"),
    ("Open.lower", "note is no unique key of t"),
    ("Open.later", "late is no unique key of t"),
    ("Open.float", "num is no unique key of t"),
    ("Open.collate", "ci is no unique key of t"),
    ("Open.half", "id is no unique key of parted"),
    ("Odd.family", "parent is no plain table"),
    ("Odd.view", "v is no plain table"),
    ("Odd.ruled", "ruled is no plain table"),
    ("Open.note", "column 2 may be NULL"),
    ("Open.is_fresh", "column 1 may be NULL"),
    (
        "Open.outer",
        "it is no plain INSERT, UPDATE or DELETE of one table",
    ),
    (
        "Open.each",
        "it compares no column with = that could be a key",
    ),
    (
        "Open.many",
        "it compares no column with = that could be a key",
    ),
    ("Open.tags", "a type that it answers can refuse a value"),
    (
        "Open.gone",
        "what its WITH has written stays when it meets no row",
    ),
    ("Call.set", "it may insert more than one row"),
    ("Call.own_set", "app.two() may give more than one row"),
    (
        "Call.wild",
        "what app.wild() has done stays when it meets no row",
    ),
    (
        "Call.wild_id",
        "what app.wild() has done stays when it meets no row",
    ),
    (
        "Call.joined",
        "what app.wild() has done stays when it meets no row",
    ),
    (
        "Call.charge",
        "what app.charge() has done stays when it meets no row",
    ),
    (
        "Call.acts",
        "what its function has done stays when it meets no row",
    ),
];

struct Blind;

#[dope_fiber::service]
impl Blind {
    async fn serve(&mut self, db: pg::Database<Seat>) -> Result<Option<i64>, pg::Error> {
        Seat::take(7).run(db).await
    }
}

#[test]
fn blind() -> Result<(), common::Error> {
    use std::str::FromStr as _;
    let server = common::Cluster::start(
        "CREATE TABLE seats (id bigint PRIMARY KEY, taken boolean);
         INSERT INTO seats VALUES (7, false);
         GRANT SELECT, UPDATE ON seats TO PUBLIC;
         CREATE ROLE guest LOGIN PASSWORD 'path'",
    )?;
    let place = format!("127.0.0.1:{}", server.port);
    let url = format!("postgres://guest:path@{place}/postgres");
    for (ddl, why) in [
        (
            "REVOKE SELECT ON pg_catalog.pg_index FROM PUBLIC",
            "42501: permission denied for table pg_index",
        ),
        (
            "REVOKE USAGE ON SCHEMA pg_catalog FROM PUBLIC",
            "this server does not tell its keys",
        ),
    ] {
        use pg::Config;
        server.sql(ddl)?;
        let Ok(config) = Config::from_str(&url);
        let end = Blind
            .run::<native::Engine, dope_test::Told, 8>(&config)
            .expect("worker")?;
        assert_eq!(end, Some(7));
        let told = format!("info {place}: Seat.take asks a second round trip, because {why}");
        assert_eq!(dope_test::Told::said(), [told]);
    }
    Ok(())
}

#[test]
fn proof() -> Result<(), common::Error> {
    let server = common::Cluster::start(
        "ALTER DATABASE postgres SET search_path = app, public;
         CREATE SCHEMA app;
         SET search_path = app, public;
         CREATE COLLATION nocase (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
         CREATE TABLE t (
             id bigint PRIMARY KEY, room int NOT NULL, seat int NOT NULL, note text,
             \"Odd \"\"name\" text UNIQUE, low text, vc varchar(20) UNIQUE,
             late int UNIQUE DEFERRABLE, part int, num numeric UNIQUE, tags int[],
             ci text COLLATE nocase, code text COLLATE nocase UNIQUE, UNIQUE (room, seat, part));
         CREATE UNIQUE INDEX ON t (low) WHERE part > 0;
         CREATE UNIQUE INDEX ON t (lower(note));
         CREATE UNIQUE INDEX ON t (ci COLLATE \"C\");
         CREATE UNIQUE INDEX ON t (seat, room) INCLUDE (note);
         CREATE TABLE parent (id int PRIMARY KEY);
         CREATE TABLE child () INHERITS (parent);
         CREATE TABLE parted (id int, day int, PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
         CREATE TABLE p1 PARTITION OF parted FOR VALUES FROM (0) TO (10);
         CREATE VIEW v AS SELECT id, room FROM t;
         CREATE TABLE ruled (id int PRIMARY KEY);
         CREATE RULE r AS ON UPDATE TO ruled DO ALSO NOTHING;
         CREATE TABLE a (id int NOT NULL);
         CREATE TABLE b (id int NOT NULL, x int NOT NULL);
         CREATE SEQUENCE s;
         CREATE FUNCTION one(n int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT n';
         CREATE FUNCTION two() RETURNS SETOF int STABLE LANGUAGE sql AS 'SELECT 1 UNION ALL SELECT 2';
         CREATE FUNCTION wild(n int) RETURNS int LANGUAGE sql AS 'SELECT n';
         CREATE FUNCTION charge(n bigint) RETURNS int LANGUAGE sql AS 'SELECT 1';
         CREATE FUNCTION gen_random_uuid() RETURNS uuid LANGUAGE sql AS 'SELECT NULL::uuid';
         CREATE SCHEMA aside;
         CREATE FUNCTION aside.lower(n int) RETURNS int LANGUAGE sql AS 'SELECT n'",
    )?;
    Proof
        .run::<native::Engine, dope_test::Told, 8>(&server.config())
        .expect("worker")?;
    let port = server.port;
    let told = dope_test::Told::said();
    let mut wanted = Vec::new();
    for (name, why) in TOLD_BY {
        wanted.push(format!(
            "info 127.0.0.1:{port}: {name} asks a second round trip, because {why}"
        ));
    }
    let mut left = told.clone();
    left.retain(|line| !wanted.contains(line));
    assert_eq!(left, [""; 0], "told and not wanted");
    wanted.retain(|line| !told.contains(line));
    assert_eq!(wanted, [""; 0], "wanted and not told");
    Ok(())
}
