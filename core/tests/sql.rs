#[test]
fn columns() {
    use cartel_core::sql::{Invalid, Names};
    use o3::data::bytes::text::Size;
    use std::num::NonZeroUsize;
    let id = ("", &["π"][..]);
    let rating = ("rating_", &["score", "count"][..]);
    let names = [id, rating, id];
    assert!(matches!(Names::new([], &[]), Err(Invalid::Width(0))));
    let columns = Names::new(names, &["attempt"]).expect("flat aliases");
    const SQL: &str = "q.\"π\",q.\"rating_score\",q.\"rating_count\",q.\"π\"";
    const ALIASES: &str = "q.f0,q.f1_f0,q.f1_f1,q.f2";
    let last = columns.start::<2>();
    assert_eq!(last.get(), 4);
    assert!(matches!(
        Names::ordinal::<1>(&[NonZeroUsize::MAX], last, 0),
        Err(error) if (error.left,error.right) == (usize::MAX, last)
    ));
    let order = Names::ordinal::<1>(&[columns.width()], last, 3).expect("ordinal");
    assert_eq!(order.as_str(), "11");
    let sizes = [columns.size::<false>("q."), columns.size::<true>("q.")];
    assert_eq!(sizes, [Ok(SQL.len()), Ok(ALIASES.len())]);
    let text = columns.join::<{ SQL.len() }, false>("q.");
    assert_eq!(text.expect("qualified").literal(), SQL);
    let text = columns.join::<{ ALIASES.len() }, true>("q.");
    assert_eq!(text.expect("aliases").literal(), ALIASES);
    assert!(
        matches!(columns.join::<1, false>("q."), Err(Size::Mismatch(n)) if n.source == SQL.len() && n.target == 1)
    );
    let flat = ("", &["rating_score"][..]);
    let short = ("rat", &["ing_count"][..]);
    for (pair, stored, at) in [
        ([id, rating], &["rating_count"][..], (1, 1)),
        ([flat, rating], &[], (1, 0)),
        ([rating, flat], &[], (0, 0)),
        ([rating, short], &[], (1, 0)),
        ([short, rating], &[], (1, 1)),
        ([id, ("r", &["s", "x", "x", "s"])], &[], (1, 2)),
    ] {
        assert!(matches!(
            Names::new(pair, stored),
            Err(Invalid::Repeat { field, column }) if (field, column) == at
        ));
    }
}

#[test]
fn writes() {
    for (sql, write) in [
        ("SELECT id FROM t WHERE id = $1", false),
        (
            "WITH w AS (UPDATE t SET a = 1 RETURNING id) SELECT id FROM w",
            true,
        ),
        ("insert into t values (1)", true),
        ("TRUNCATE t", true),
        ("CREATE TABLE t(x)", true),
        ("REFRESH MATERIALIZED VIEW t", true),
        ("CALL f()", true),
        ("SELECT replace('a','a','b')", false),
        (
            "SELECT t. /* key */ update FROM t FOR /* lock */ UPDATE",
            false,
        ),
        ("SELECT 1 FROM t FOR UPDATE", false),
        ("SELECT 1 FROM t FOR NO KEY UPDATE SKIP LOCKED", false),
        (
            "SELECT 'delete', \"update\", t.merge FROM t -- insert\n",
            false,
        ),
        ("SELECT /* update /* delete */ insert */ 1", false),
        ("SELECT $$delete$$, $a$insert$a$, $1", false),
        ("SELECT E'it\\'s', 'x'' delete' FROM t", false),
        ("SELECT updated, deleted_at FROM inserts", false),
        ("SELECT 1; DELETE FROM t", true),
        ("SELECT 1 - 2, 'unterminated", false),
        ("", false),
        ("SET LOCAL lock_timeout = '1s'", true),
        ("LOCK TABLE t IN SHARE MODE", true),
        ("NOTIFY orders, 'new'", true),
        ("SELECT set, reset, lock FROM settings", false),
        (
            "WITH a AS (SELECT ARRAY[']']), b AS (DELETE FROM t RETURNING id) SELECT * FROM b",
            true,
        ),
        ("SELECT 1 ` 2, (WITH b AS (DELETE FROM t) SELECT 1)", true),
        ("SELECT id INTO copy FROM t", true),
        ("SELECT \"into\", t.into, 'into' FROM t", false),
    ] {
        assert_eq!(
            cartel_core::sql::Words::<false>(sql).verb().is_write(),
            write,
            "{sql}"
        );
    }
}

#[test]
fn session() {
    for (sql, stays) in [
        ("SET TIME ZONE 'UTC'", true),
        ("set session statement_timeout = 1", true),
        ("SET ROLE guest", true),
        ("RESET ALL", true),
        ("DISCARD ALL", true),
        ("SET LOCAL ROLE guest", false),
        ("set /* now */ transaction READ ONLY", false),
        ("SET CONSTRAINTS ALL DEFERRED", false),
        ("UPDATE t SET a = 1", false),
        ("SELECT reset, discard FROM set", false),
        ("LISTEN orders", true),
        ("UNLISTEN *", true),
        ("DEALLOCATE ALL", true),
        ("LOAD 'auto_explain'", true),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT 1", true),
        ("DECLARE c CURSOR WITHOUT HOLD FOR SELECT 1", false),
        ("DECLARE c CURSOR FOR SELECT 1", false),
        ("FETCH 10 FROM c", false),
    ] {
        assert_eq!(
            cartel_core::sql::Words::<false>(sql).verb().is_session(),
            stays,
            "{sql}"
        );
    }
}

#[test]
fn conflict() {
    for (sql, wanted) in [
        (
            "INSERT INTO t VALUES(1) ON CONFLICT (id) DO /* a */ nothing",
            true,
        ),
        ("INSERT INTO t VALUES('ON CONFLICT DO NOTHING')", false),
        (
            "INSERT INTO t VALUES(1) ON CONFLICT (id) DO UPDATE SET x=1",
            false,
        ),
    ] {
        assert_eq!(
            cartel_core::sql::Words::<false>(sql).is_optional(),
            wanted,
            "{sql}"
        );
    }
}

const SETS: &str = "generate_series unnest";

#[test]
fn plain() {
    use cartel_core::sql::{Plain, Reach};
    for (sql, table) in [
        ("INSERT INTO t VALUES (1)", "t"),
        (
            r#"INSERT INTO "t" AS q0 ("id","n") VALUES ($1,($2 + 1)) ON CONFLICT ("id") DO UPDATE SET "n" = 1 RETURNING q0."id""#,
            r#""t""#,
        ),
        (
            "insert into a.t (id) overriding system value values (ARRAY[1, 2]) returning id",
            "a.t",
        ),
        ("INSERT INTO t DEFAULT VALUES RETURNING id;", "t"),
        (
            "INSERT INTO t VALUES (now(), lower($1), gen_random_uuid(), nextval('s')) RETURNING id",
            "t",
        ),
        (
            "INSERT INTO t VALUES ((SELECT unnest(ARRAY[1])), ARRAY(SELECT generate_series(1, 3)))",
            "t",
        ),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT (id) WHERE n > 0 DO UPDATE SET n = (SELECT 1 WHERE true)",
            "t",
        ),
    ] {
        let plain = Plain::read(sql, SETS).expect(sql);
        assert_eq!((plain.reach, plain.table), (Reach::One, table), "{sql}");
    }
    for sql in [
        "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING RETURNING id",
        "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 1 WHERE t.n < 5 RETURNING id",
        "INSERT INTO t VALUES (1) ON CONFLICT (id) DO SELECT WHERE t.n < 5 RETURNING id",
    ] {
        let plain = Plain::read(sql, SETS).expect(sql);
        assert_eq!(plain.reach, Reach::Most, "{sql}");
    }
    for sql in [
        "INSERT INTO t VALUES (unnest($1::int[])) RETURNING id",
        "INSERT INTO t VALUES (1, coalesce(1, pg_catalog.Generate_Series(1, 2))) RETURNING id",
        "INSERT INTO t VALUES (ARRAY[unnest($1)]) ON CONFLICT DO NOTHING RETURNING id",
        "INSERT INTO t VALUES (1), (2) RETURNING id",
        "INSERT INTO t VALUES (1) UNION ALL SELECT 2 RETURNING id",
        "INSERT INTO t (id) (VALUES (1), (2)) RETURNING id",
        "INSERT INTO t SELECT 1 RETURNING id",
        "INSERT INTO t WITH x AS (SELECT 1) SELECT * FROM x RETURNING id",
        "UPDATE t SET n = 1 RETURNING id",
        "UPDATE t SET n = 1 WHERE id = $1 OR n = $2 RETURNING id",
        "UPDATE t SET n = 1 WHERE n BETWEEN 1 AND id = $1 RETURNING id",
        "UPDATE t SET n = 1 WHERE CASE WHEN a THEN b AND id = $1 END RETURNING id",
        "UPDATE t SET n = 1 WHERE (id = $1) IS NOT TRUE RETURNING id",
        "UPDATE t SET n = 1 WHERE NOT id = $1 RETURNING id",
        "UPDATE t SET n = 1 WHERE NOT (id = $1) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = $1 + n RETURNING id",
        "UPDATE t SET n = 1 WHERE id = $1::int RETURNING id",
        "UPDATE t SET n = 1 WHERE id = n RETURNING id",
        "UPDATE t SET n = 1 WHERE id <= $1 RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT max(id) FROM t) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT n FROM t LIMIT 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM u LIMIT 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t AS q (n, id)) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t JOIN u USING (id)) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t, u WHERE u.n = 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT q.id FROM t q WHERE q.n = t.n) RETURNING id",
        "UPDATE t AS o SET n = 1 WHERE id = (SELECT id FROM t WHERE f(o)) RETURNING id",
        "UPDATE t AS o SET n = 1 WHERE id = (SELECT id FROM t WHERE f(O)) RETURNING id",
        r#"UPDATE t AS o SET n = 1 WHERE id = (SELECT id FROM t WHERE f("o")) RETURNING id"#,
        r#"UPDATE t AS "o" SET n = 1 WHERE id = (SELECT id FROM t WHERE n = o.n) RETURNING id"#,
        r#"UPDATE t AS o SET n = 1 WHERE id = (SELECT id FROM t WHERE f(U&"\006f")) RETURNING id"#,
        r#"UPDATE "a.b" SET n = 1 WHERE id = (SELECT i.id FROM "a.b" AS i WHERE i.id = "a.b".id) RETURNING id"#,
        r#"UPDATE s."a.b" SET n = 1 WHERE id = (SELECT i.id FROM s."a.b" AS i WHERE f("a.b")) RETURNING id"#,
        r#"UPDATE "a.b" SET n = 1 WHERE "b".id = $1 RETURNING id"#,
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t WHERE n = 1 UNION SELECT n FROM u) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT DISTINCT id FROM t) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t LIMIT 1) + n RETURNING id",
        "UPDATE t SET n = 1 WHERE id IN (SELECT id FROM t LIMIT 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE (id, n) = (SELECT n, id FROM t LIMIT 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE (id, n) = (SELECT id FROM t LIMIT 1) RETURNING id",
        "UPDATE t SET n = 1 WHERE id = ANY($1) RETURNING id",
        "UPDATE t AS a SET n = 1 WHERE t.id = $1 RETURNING id",
        r#"UPDATE t AS "a" SET n = 1 WHERE "A".id = $1 RETURNING "a".id"#,
        "UPDATE t SET n = 1 WHERE E'x' = $1 RETURNING id",
        "UPDATE t SET n = 1 WHERE id = 1.5 RETURNING id",
        "UPDATE t SET n = 1 WHERE id = $99999 RETURNING id",
        "UPDATE t SET n = 1 WHERE tags = ARRAY['x] AND id = $1 AND note = '] RETURNING id",
        "UPDATE t SET n = 1 WHERE flags = ARRAY[a AND id = $1 AND b] RETURNING id",
        "DELETE FROM t WHERE (id, n) = ($1, $2) RETURNING id",
        "DELETE FROM t /* WHERE id = 1 */ RETURNING id",
    ] {
        let plain = Plain::read(sql, SETS).expect(sql);
        assert!(
            plain.reach == Reach::Any && plain.names().is_empty(),
            "{sql}"
        );
    }
    for sql in [
        "WITH x AS (SELECT 1) UPDATE t SET n = 1 WHERE id = 1 RETURNING id",
        "SELECT pay(1)",
        "UPDATE t SET n = 1 FROM u WHERE t.id = $1 RETURNING t.id",
        "UPDATE t SET n = 1 FROM a LEFT JOIN b ON a.id = b.id WHERE t.id = $1 RETURNING b.x",
        "DELETE FROM t USING u WHERE t.id = $1 RETURNING u.x",
        "DELETE FROM t WHERE id = $1 RETURNING new.id",
        "INSERT INTO t VALUES (1) RETURNING OLD.id",
        r#"INSERT INTO t VALUES (1) RETURNING "old".id"#,
        r#"DELETE FROM t WHERE id = $1 RETURNING "new" . id"#,
        r#"INSERT INTO t VALUES (1) RETURNING U&"\006fld".id"#,
        "UPDATE t SET n = 1 WHERE id = $1 RETURNING WITH (OLD AS o) o.id",
        "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE RETURNING t.id",
        r#"UPDATE U&"jobs" SET n = 1 WHERE id = $1 RETURNING id"#,
        r#"DELETE FROM U&"jobs" WHERE id = $1 RETURNING id"#,
        r#"INSERT INTO U&"jobs" VALUES (1) RETURNING id"#,
        "",
    ] {
        assert_eq!(Plain::read(sql, SETS), None, "{sql}");
    }
    for (sql, table, names) in [
        (
            r#"UPDATE "jobs" AS q0 SET "done" = (n = 1 OR n = 2),"n" = ARRAY[$2] WHERE q0."id" = $1 AND (NOT q0."done") RETURNING q0."id""#,
            "\"jobs\"",
            &[("\"id\"", 1)][..],
        ),
        (
            "delete from only app.jobs * j where j.room = $12 and 'x' = j.\"Kind\" and n < 3 returning 1",
            "app.jobs",
            &[("room", 12), ("\"Kind\"", 0)],
        ),
        (
            "DELETE FROM app.jobs WHERE jobs.id = $1",
            "app.jobs",
            &[("id", 1)],
        ),
        (
            r#"UPDATE s."a.b" SET n = n & 1 WHERE "a.b".id = $1 RETURNING id"#,
            r#"s."a.b""#,
            &[("id", 1)],
        ),
        (
            r#"UPDATE "jobs" AS q0 SET "done" = true WHERE q0."id" = (SELECT q1."id" FROM "jobs" AS q1 WHERE (NOT q1."done") ORDER BY q1."due" LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING q0."id""#,
            "\"jobs\"",
            &[("\"id\"", 0)],
        ),
        (
            r#"UPDATE "jobs" AS q0 SET "n" = 1 WHERE (q0."id",q0."due") = (SELECT q1."id",q1."due" FROM "jobs" AS q1 LIMIT 1)"#,
            "\"jobs\"",
            &[("\"id\"", 0), ("\"due\"", 0)],
        ),
        (
            "delete from app.jobs where n = 1 and ((jobs.id = (select id from app.jobs where jobs.n in (select n from u) order by due))) and m = $2",
            "app.jobs",
            &[("n", 0), ("id", 0), ("m", 2)],
        ),
        (
            "DELETE FROM jobs WHERE id = (SELECT j.id FROM jobs j WHERE j.n = 1) RETURNING id",
            "jobs",
            &[("id", 0)],
        ),
        (
            "UPDATE t SET n = 1 WHERE (a = $1 AND (b = $2)) AND c = 3 AND d = 4 AND e = 5;",
            "t",
            &[("a", 1), ("b", 2), ("c", 0), ("d", 0)],
        ),
    ] {
        let plain = Plain::read(sql, SETS).expect(sql);
        assert_eq!((plain.table, plain.names()), (table, names), "{sql}");
    }
    const HERE: Option<Plain> = Plain::read("DELETE FROM t WHERE id = $1", SETS);
    assert!(HERE.is_some_and(|plain| !plain.names().is_empty()));
}

#[test]
fn called() {
    const WORDS: &str = "on set values";
    const KNOWN: &str = "close\nlower\n";
    for (sql, names) in [
        (
            "INSERT INTO t (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET (n) = (lower($2))",
            &[("lower", true)][..],
        ),
        ("INSERT INTO s.t (id) VALUES (pay(1))", &[("pay", false)]),
        ("INSERT INTO t AS x (id) VALUES (1)", &[]),
        (
            "MERGE INTO t USING u ON (t.id = u.id) WHEN NOT MATCHED THEN INSERT (id) VALUES (1)",
            &[],
        ),
        (
            r#"UPDATE t SET (a, b) = (s.Pay($1), "Pay"(2)) WHERE my.lower(x) = lower('pay(1)')"#,
            &[
                ("s.Pay", false),
                ("\"Pay\"", false),
                ("my.lower", false),
                ("lower", true),
            ],
        ),
        (
            r#"SELECT Close($1), "Close"($1), "my.x" . pay (1), pg_catalog . lower('a')"#,
            &[
                ("Close", true),
                ("\"Close\"", false),
                ("\"my.x\" . pay", false),
                ("pg_catalog . lower", true),
            ],
        ),
        (
            "WITH x (n) AS (SELECT 1) DELETE FROM t WHERE NOT pay(id)",
            &[("pay", false)],
        ),
    ] {
        let mut called = cartel_core::sql::Words::<false>(sql).called();
        let mut met = Vec::new();
        while let Some(call) = called.next(WORDS) {
            assert_eq!(call.is_fixed(), call.text.starts_with("pg_catalog"));
            met.push((call.text, call.is_known(KNOWN)));
        }
        assert_eq!(met, names, "{sql}");
    }
}

#[test]
fn verbs() {
    let text = |text| cartel_core::sql::Words::<false>(text).verb();
    assert!(!text("TRUNCATE t").is_counted());
    assert!(text("WITH x AS (SELECT 1) UPDATE t SET i = 0").is_counted());
    assert!(text("WITH x AS (DELETE FROM t RETURNING i) SELECT i FROM x").is_query());
    assert!(
        cartel_core::sql::Words::<true>("SELECT [delete], `insert` FROM t")
            .verb()
            .is_query()
    );
    assert!(
        !cartel_core::sql::Words::<true>("SELECT [delete], `insert` FROM t")
            .verb()
            .is_write()
    );
}

#[test]
fn locked() {
    for (sql, locks) in [
        ("SELECT id FROM t WHERE id = $1 FOR UPDATE", true),
        ("SELECT id FROM t FOR NO KEY UPDATE SKIP LOCKED", true),
        ("SELECT id FROM t LIMIT 1 for share of t", true),
        ("SELECT id FROM (SELECT id FROM t FOR UPDATE) q", false),
        (
            "UPDATE t SET n = 1 WHERE id = (SELECT id FROM t FOR UPDATE)",
            false,
        ),
        (
            "WITH q AS (SELECT id FROM t FOR UPDATE) DELETE FROM t",
            false,
        ),
        ("SELECT substring(a FOR 3), 'FOR UPDATE' FROM t", false),
    ] {
        assert_eq!(
            cartel_core::sql::Words::<false>(sql).is_locked(),
            locks,
            "{sql}"
        );
    }
}

#[test]
fn control() {
    for sql in [
        "BEGIN",
        "start transaction",
        "/* now */ COMMIT;",
        "SAVEPOINT s",
        "RELEASE s",
        "END",
        "PREPARE TRANSACTION 'x'",
    ] {
        assert!(
            cartel_core::sql::Words::<false>(sql).verb().is_control(),
            "{sql}"
        );
        assert!(
            cartel_core::sql::Words::<true>(sql).verb().is_control(),
            "{sql}"
        );
    }
    for sql in [
        "CREATE TRIGGER t AFTER INSERT ON a BEGIN UPDATE b SET n = 1; END",
        "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1; END",
        "COMMIT PREPARED 'x'",
        "rollback prepared 'x'",
        "SELECT begin, commit FROM t",
        "UPDATE t SET release = 1",
        "CALL work()",
    ] {
        assert!(
            !cartel_core::sql::Words::<false>(sql).verb().is_control(),
            "{sql}"
        );
    }
}

#[test]
fn slots() {
    let sql = b"SELECT '$1''$2', \"$2\", [$3], `$4`, $12 /* $5 */ -- $6\n, $1";
    assert_eq!(
        &cartel_core::sql::Words::slots(sql),
        b"SELECT '$1''$2', \"$2\", [$3], `$4`, ?12 /* $5 */ -- $6\n, ?1"
    );
}

#[test]
fn settle() {
    use cartel_core::sql::Failure;
    type End = Failure<u8, u8>;
    assert!(matches!(End::settle(Ok(3), Ok(())), Ok(3)));
    assert!(matches!(
        End::settle(Ok(3), Err(1)),
        Err(Failure::Finish(1))
    ));
    assert!(matches!(
        End::settle::<()>(Err(2), Ok(())),
        Err(Failure::Step(2))
    ));
    assert!(matches!(
        End::settle::<()>(Err(2), Err(1)),
        Err(Failure::Both {
            cause: 2,
            finish: 1
        })
    ));
}

#[test]
fn args() {
    for (sql, count) in [
        ("SELECT 1", 0),
        ("SELECT $1, $3", 3),
        ("SELECT $12::int, $2, '$14', $$ $15 $$ -- $16", 12),
        ("SELECT a$7 FROM t", 0),
        ("SELECT a ? 1 FROM t", 0),
    ] {
        assert_eq!(cartel_core::sql::Words::<false>(sql).args(), count, "{sql}");
    }
    assert_eq!(
        cartel_core::sql::Words::<true>("SELECT ?1, ?12, '?13'").args(),
        12
    );
    for (sql, is_many) in [
        ("SELECT 1; SELECT 2", true),
        ("SELECT 1; -- SELECT 2", false),
        ("SELECT ';'; ;", false),
        (
            "CREATE TRIGGER t AFTER INSERT ON a BEGIN DELETE FROM b; DELETE FROM c; END",
            false,
        ),
    ] {
        assert_eq!(
            cartel_core::sql::Words::<true>(sql).is_many(),
            is_many,
            "{sql}"
        );
    }
}

#[test]
fn pair() {
    use cartel_core::sql::Column;

    const fn leaf(leaf: u8) -> Column<u8> {
        Column::Value { leaf, null: false }
    }

    const fn group(items: &'static [Column<u8>]) -> Column<u8> {
        Column::Group { items, null: false }
    }

    fn is_same(one: &Column<u8>, two: &Column<u8>) -> bool {
        let mut at = 0;
        loop {
            use cartel_core::sql::Pair;
            match one.pair(two, at) {
                Pair::Leaves(a, b) if a == b => {}
                Pair::Same => {}
                Pair::End => return true,
                Pair::Leaves(..) | Pair::Apart => return false,
            }
            at += 1;
        }
    }

    const PAIR: Column<u8> = group(&[leaf(1), leaf(2)]);
    const WHOLE: Column<u8> = group(&[leaf(0), PAIR.optional()]);
    const BOTH: Column<u8> = group(&[PAIR.optional(), PAIR.optional()]);
    const NESTED: Column<u8> = group(&[leaf(0), group(&[leaf(1), group(&[leaf(2)])]).optional()]);
    const SINGLE: Column<u8> = group(&[PAIR.optional(), group(&[PAIR.optional()])]);
    assert!(is_same(&WHOLE, &NESTED) && is_same(&BOTH, &SINGLE));

    const FLAT: Column<u8> = group(&[leaf(0), leaf(1).optional(), leaf(2).optional()]);
    const INNER: Column<u8> = group(&[leaf(0), group(&[leaf(1).optional(), leaf(2).optional()])]);
    const HALF: Column<u8> = group(&[leaf(0), group(&[leaf(1), leaf(2).optional()]).optional()]);
    const OTHER: Column<u8> = group(&[leaf(0), group(&[leaf(1), leaf(3)]).optional()]);
    for other in [FLAT, INNER, HALF, OTHER, BOTH] {
        assert!(!is_same(&WHOLE, &other), "{other:?}");
    }

    const FOUR: Column<u8> = group(&[leaf(1), leaf(2), leaf(1), leaf(2)]).optional();
    for other in [BOTH.optional(), FOUR] {
        assert!(!is_same(&BOTH, &other), "{other:?}");
    }
}
