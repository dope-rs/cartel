pub mod common;

use pg::sql;

struct Find;

impl pg::Query for Find {
    type Model = ();
    type Params<'a> = (i32, (&'a str, (Option<i64>, ())));
    type Answer = sql::One<(i32, String)>;
    const INDEX: usize = 0;
    const NAME: &str = "q";
    const SQL: &str = "SELECT $1,$2 WHERE $3 IS NULL";
}

impl pg::Holds<()> for Find {
    const FIRST: usize = 0;
}

impl pg::Catalog for Find {
    const LISTS: &[&[pg::Stmt]] = &[&[pg::Stmt::of::<Self>()]];

    fn read(_: usize, _: u64, _: &[u8]) -> Result<(), pg::Error> {
        Ok(())
    }
}

const PARSE: &[u8] = b"P\0\0\0\x32q\0SELECT $1,$2 WHERE $3 IS NULL\0\0\x03\0\0\0\x17\0\0\0\x19\0\0\0\x14D\0\0\0\x07Sq\0S\0\0\0\x04";
const BIND: &[u8] = b"B\0\0\0\x24\0q\0\0\x01\0\x01\0\x03\0\0\0\x04\0\0\0\x07\0\0\0\x01a\xff\xff\xff\xff\0\x02\0\x01\0\0E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04";
const TYPES: &[u8] = b"t\0\0\0\x12\0\x03\0\0\0\x17\0\0\0\x19\0\0\0\x14";
const RIGHT: &[u8] = b"T\0\0\0\x2f\0\x02id\0\0\0\0\0\0\0\0\0\0\x17\0\x04\xff\xff\xff\xff\0\0s\0\0\0\0\0\0\0\0\0\x04\x13\xff\xff\xff\xff\xff\xff\0\0";

struct Prepare(common::Peer);

#[dope_fiber::service]
impl Prepare {
    async fn serve(&mut self, db: pg::Database<Find>) {
        use crate::common::wire::{BOUND, DONE, HELLO, IDLE, READY};
        let peer = &mut self.0;
        let parsed = b"1\0\0\0\x04".as_slice();
        peer.step(HELLO, READY);
        peer.parse(PARSE, &[parsed, TYPES, RIGHT, IDLE].concat());
        let row = b"D\0\0\0\x13\0\x02\0\0\0\x04\0\0\0\x07\0\0\0\x01a";
        peer.step(BIND, &[BOUND, row, DONE, IDLE].concat());
        let find = || {
            use pg::Exec;
            let exec = Exec::<Find>((7, ("a", (None, ()))));
            exec.run(db).into_owned()
        };
        let found = peer.answers(find()).await;
        assert_eq!(found, Ok((7, "a".into())));

        let name = "q";
        for (types, columns, why) in [
            (
                TYPES,
                b"T\0\0\0\x2f\0\x02id\0\0\0\0\0\0\0\0\0\0\x14\0\x08\xff\xff\xff\xff\0\0s\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0".as_slice(),
                pg::Error::Type { name, column: 1, wanted: 23, found: 20 },
            ),
            (
                TYPES,
                b"T\0\0\0\x42\0\x03a\0\0\0\0\0\0\0\0\0\0\x17\0\x04\xff\xff\xff\xff\0\0b\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0c\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0",
                pg::Error::Columns { name, wanted: 2, found: 3 },
            ),
            (
                b"t\0\0\0\x0e\0\x02\0\0\0\x17\0\0\0\x19",
                RIGHT,
                pg::Error::Params { name, wanted: 3, found: 2 },
            ),
        ] {
            peer.eof = true;
            peer.drive().await;
            peer.step(HELLO, READY);
            peer.parse(PARSE, &[parsed, types, columns, IDLE].concat());
            let close = b"C\0\0\0\x07Sq\0S\0\0\0\x04";
            peer.step(close, &[b"3\0\0\0\x04", IDLE].concat());
            assert_eq!(peer.answers(find()).await.err(), Some(why));
        }

        peer.eof = true;
        peer.drive().await;
        for (answer, why) in [
            (
                [parsed, TYPES, b"T\0\0\0\x08\0\x02id"].concat(),
                pg::Error::Broken("unterminated column name"),
            ),
            (b"D\0\0\0\x06\0\0".into(), pg::Error::Order { tag: b'D' }),
            (
                [parsed, TYPES, RIGHT, parsed].concat(),
                pg::Error::Order { tag: b'1' },
            ),
        ] {
            use pg::Fault;
            peer.step(HELLO, READY);
            peer.parse(PARSE, &answer);
            let end = peer.answers(find()).await;
            let Err(pg::Error::Fault(Fault::Denied(cause))) = end else {
                panic!("{end:?} for {why}")
            };
            assert_eq!(*cause, why);
        }
    }
}

#[test]
fn prepare() {
    for chunk in [1, 65536] {
        use crate::common::Play;
        Play(1).run(Prepare(common::Peer::new(chunk)));
    }
}

fn refusal(sql: &str, calls: Option<pg::Calls>) -> Option<String> {
    let why = pg::Stmt::refusal(sql, calls, true)?;
    Some(why.text().into())
}

#[test]
fn raw() {
    for (sql, word) in [
        ("BEGIN", "db.begin()"),
        ("start transaction", "db.begin()"),
        ("/* now */ COMMIT", "tx.commit()"),
        ("ROLLBACK TO SAVEPOINT s", "tx.rollback()"),
        ("SAVEPOINT s", "tx.savepoint()"),
        ("PREPARE TRANSACTION 'x'", "two-phase"),
        ("PREPARE q AS SELECT 1", "prepared on each connection"),
        ("EXECUTE q(1)", "prepared on each connection"),
        ("LISTEN orders", "pg::Listen"),
        ("COPY t FROM STDIN", "unnest"),
        ("COPY (SELECT 1) TO STDOUT", "Stream<T>"),
        ("SELECT pg_advisory_lock($1)", "pg_advisory_xact_lock"),
        (
            "SELECT pg_catalog.Pg_Try_Advisory_Lock (1, 2)",
            "pg_advisory_xact_lock",
        ),
        ("SELECT pg_advisory_unlock_all()", "pg_advisory_xact_lock"),
        (
            "SELECT set_config('app.user', $1, false)",
            "set_config(name, value, true)",
        ),
        (
            "SELECT set_config('a', 'b', true), set_config('a', 'b', false)",
            "set_config(name, value, true)",
        ),
        (
            "SELECT set_config($1, $2, $3)",
            "set_config(name, value, true)",
        ),
        (
            "SELECT set_config('a', coalesce($1, true), NOT true)",
            "set_config(name, value, true)",
        ),
        ("CREATE TEMP TABLE t (id int)", "WITH rows AS"),
        ("CREATE LOCAL TEMPORARY VIEW v AS SELECT 1", "WITH rows AS"),
        ("SELECT * INTO TEMP t FROM u", "WITH rows AS"),
        ("SET TIME ZONE 'UTC'", "SET LOCAL"),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT 1", "SET LOCAL"),
        ("LOAD 'auto_explain'", "SET LOCAL"),
    ] {
        let why = refusal(sql, None).expect(sql);
        assert!(why.contains(word), "{sql}: {why:?}");
    }
    for sql in [
        "SELECT 'pg_advisory_lock(1)', set_config FROM t",
        "SELECT pg_advisory_xact_lock($1)",
        "SELECT set_config('app.user', $1, true)",
        "SELECT set_config('app.user', left('a', 1), is_local => true)",
        "CREATE TEMP TABLE t (id int) ON COMMIT DROP",
        "CREATE TABLE temp (id int)",
        "CREATE UNLOGGED TABLE t (id int)",
        "COPY t FROM '/tmp/rows'",
        "COMMIT PREPARED 'x'",
        "SELECT prepare, copy, stdin FROM t",
        "SET LOCAL statement_timeout = 100",
        "UPDATE t SET temp = 1",
    ] {
        assert_eq!(refusal(sql, None), None, "{sql}");
    }
}

#[test]
fn own() {
    for sql in [
        "SELECT pay($1)",
        "SELECT * FROM pay($1) AS p(id, sum)",
        "SELECT id FROM t WHERE Pay (id)",
        "SELECT id FROM t WHERE NOT pay(id)",
        "SELECT CASE WHEN pay(id) THEN 1 END FROM t",
        "SELECT my.lower('A')",
        "SELECT \"Lower\"('A')",
        "WITH a AS (SELECT pay(1)) SELECT 1",
        "SELECT query_to_xml('DELETE FROM t', true, true, '')",
        "SELECT x FROM t ORDER BY pay(x)",
        "SELECT a AT TIME ZONE pay(1) FROM t",
    ] {
        let why = refusal(sql, None).expect(sql);
        for word in ["() is no function that we know", "#[write]", "#[read]"] {
            assert!(why.contains(word), "{sql}: {why}");
        }
        assert_eq!(refusal(sql, Some(pg::Calls::Read)), None, "{sql}");
        assert_eq!(refusal(sql, Some(pg::Calls::Write)), None, "{sql}");
    }
    for sql in [
        "SELECT lower(name), COUNT(*), pg_catalog.upper(name), \"lower\"('a') FROM t",
        "SELECT now(), gen_random_uuid(), coalesce(a, 1), CAST(b AS numeric(10, 2)) FROM t",
        "SELECT * FROM unnest($1::int[], $2::text[]) AS u(id, name)",
        "SELECT * FROM generate_series(1, 3) g(n), jobs j (id, room) WHERE n IN (1, 2)",
        "SELECT row_number() OVER (PARTITION BY a ORDER BY b), sum(a) FILTER (WHERE b) FROM t",
        "SELECT lower(name), nextval('s') FROM t",
    ] {
        assert_eq!(refusal(sql, None), None, "{sql}");
        assert_eq!(refusal(sql, Some(pg::Calls::Read)), None, "{sql}");
    }
    for sql in [
        "SELECT 'pay(1)', $$ pay(1) $$ FROM t -- pay(1)",
        "SELECT a || (b) FROM t WHERE (a, b) = ANY (SELECT 1, 2) AND (NOT (c))",
        "SELECT pg_catalog.lower(name) FROM t WHERE id IN (1, 2)",
        "WITH RECURSIVE a(n) AS (VALUES (1)), b (n) AS (SELECT n FROM a) SELECT EXISTS (SELECT 1)",
    ] {
        assert_eq!(refusal(sql, None), None, "{sql}");
        let why = refusal(sql, Some(pg::Calls::Read)).expect(sql);
        assert!(
            why.contains("no function that can be one of yours"),
            "{sql}: {why}"
        );
    }
    let many = (0..33).map(|n| format!("lower{n}()")).collect::<Vec<_>>();
    let many = format!("INSERT INTO t SELECT {}", many.join(", "));
    assert_eq!(
        refusal(&many, None),
        None,
        "a write is refused for its many calls"
    );
    for sql in [
        "SELECT pg_notify('a', 'b')",
        "SELECT setval('s', 1)",
        "INSERT INTO t SELECT pay(1)",
        "WITH a AS (DELETE FROM t RETURNING id) SELECT pay(id) FROM a",
    ] {
        assert_eq!(refusal(sql, None), None, "{sql}");
        for says in [pg::Calls::Read, pg::Calls::Write] {
            let why = refusal(sql, Some(says)).expect(sql);
            assert!(why.contains("remove"), "{sql}: {why}");
        }
    }
}

#[test]
fn gives() {
    for (sql, calls, is_right) in [
        ("SELECT count(*) FROM t", None, false),
        ("SELECT pay(1)", Some(pg::Calls::Read), false),
        ("SELECT pay(1)", Some(pg::Calls::Write), true),
        ("SELECT pg_notify('a', 'b')", None, true),
        ("DELETE FROM t", None, true),
        (
            "WITH a AS (DELETE FROM t RETURNING id) SELECT id FROM a",
            None,
            false,
        ),
    ] {
        let why = pg::Stmt::refusal(sql, calls, false);
        assert_eq!(why.is_none(), is_right, "{sql}");
    }
}
