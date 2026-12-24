use sqlite::Query as _;

pub mod common;

#[derive(sqlite::Table)]
#[table("data")]
pub struct Data {
    n: i32,
    s: Option<String>,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE data(n INTEGER PRIMARY KEY,s TEXT)",
    "INSERT INTO data VALUES(1,NULL),(2,'x'),(3,'x')"
])])]
impl Data {
    pub fn math() -> Vec<(i32, Option<i64>, Option<i32>, String, i64)> {
        Self::select(|d| {
            (
                abs(least(d.n, greatest(d.n, 4))),
                cast::<i64>(d.n % 2),
                (d.n + 1) * 2 / (d.n - 1),
                coalesce(d.s, "x"),
                unixepoch(),
            )
        })
    }

    pub fn total() -> Vec<(i64, i64, i64, Option<i64>, Option<f64>, Option<i32>)> {
        Self::select(|d| {
            (
                count(),
                count(distinct(d.s)),
                count(d.n).filter(d.n > 1),
                sum(d.n),
                avg(d.n),
                max(d.n),
            )
        })
    }

    pub fn sorted(s: Option<String>) -> Vec<(i32, String, bool, i64, i64)> {
        Self::select(|d| {
            (
                d.n,
                concat(d.s, "!"),
                d.s.is_not_distinct_from(s),
                rank().over(order_by(d.s.desc())),
                count().filter(d.s.is_null()).over(partition_by(d.s)),
            )
        })
        .order_by(|d| (d.s, d.n))
    }

    pub fn test(n: Option<i32>) -> Vec<(bool, bool, bool, Option<bool>, Option<bool>)> {
        Self::select(|d| {
            (
                d.s.is_not_null(),
                d.n.is_distinct_from(n),
                (!(d.n == n)).is_true(),
                d.s.glob("x*"),
                d.n == Self::select(|x| min(x.n)),
            )
        })
        .filter(|d| {
            (n.is_null() || d.n == n)
                && !(d.n < 0).is_true()
                && (d.n != 1).is_false()
                && d.n.in_(Self::select(|x| x.n))
                && exists(Self::select(|x| x.n))
        })
    }

    pub fn groups() -> Vec<(Option<String>, i64, Option<i32>, Option<i32>)> {
        Self::select(|d| {
            (
                d.s,
                dense_rank().over(order_by(d.s.asc().nulls_first())),
                lag(max(d.n)).over(order_by(d.s.desc().nulls_last())),
                lead(min(d.n), 1).over(order_by(d.s)),
            )
        })
        .group_by(|d| d.s)
        .having(|d| count() > 1)
    }
}

#[test]
fn queries() {
    assert_eq!(
        data::Total::SQL,
        r#"SELECT COUNT(*),COUNT(DISTINCT q0."s"),COUNT(q0."n") FILTER (WHERE (q0."n" > 1)),SUM(q0."n"),AVG(q0."n"),MAX(q0."n") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Math::SQL,
        r#"SELECT abs(min(q0."n",max(q0."n",4))),CAST((q0."n" % 2) AS bigint),(((q0."n" + 1) * 2) / (q0."n" - 1)),coalesce(q0."s",'x'),unixepoch() FROM "data" AS q0"#
    );
    assert_eq!(
        data::Sorted::SQL,
        r#"SELECT q0."n",concat(q0."s",'!'),(q0."s" IS NOT DISTINCT FROM ?1),RANK() OVER (ORDER BY q0."s" DESC NULLS FIRST),COUNT(*) FILTER (WHERE (q0."s" IS NULL)) OVER (PARTITION BY q0."s") FROM "data" AS q0 ORDER BY q0."s" NULLS LAST,q0."n""#
    );
    assert_eq!(
        data::Groups::SQL,
        r#"SELECT q0."s",DENSE_RANK() OVER (ORDER BY q0."s" ASC NULLS FIRST),LAG(MAX(q0."n")) OVER (ORDER BY q0."s" DESC NULLS LAST),LEAD(MIN(q0."n"),1) OVER (ORDER BY q0."s" NULLS LAST) FROM "data" AS q0 GROUP BY q0."s" HAVING COUNT(*) > 1"#
    );
    assert_eq!(
        data::Test::SQL,
        r#"SELECT (q0."s" IS NOT NULL),(q0."n" IS DISTINCT FROM ?1),((NOT (q0."n" = ?1)) IS TRUE),(q0."s" GLOB 'x*'),(q0."n" = (SELECT MIN(q1."n") FROM "data" AS q1)) FROM "data" AS q0 WHERE ((((((?1 IS NULL) OR (q0."n" = ?1)) AND (NOT ((q0."n" < 0) IS TRUE))) AND ((q0."n" <> 1) IS FALSE)) AND (q0."n" IN (SELECT q1."n" FROM "data" AS q1))) AND EXISTS (SELECT q1."n" FROM "data" AS q1))"#
    );
}

#[test]
fn server() -> Result<(), sqlite::Error> {
    use crate::common::file;
    let (_dir, config) = file("expr");
    let db = config.stage::<Data>()?;
    assert_eq!(
        Data::total().run(&db)?,
        [(3, 1, 2, Some(6), Some(2.0), Some(3))]
    );
    assert_eq!(
        Data::sorted(None).run(&db)?,
        [
            (2, "x!".into(), false, 2, 0),
            (3, "x!".into(), false, 2, 0),
            (1, "!".into(), true, 1, 1),
        ]
    );
    assert_eq!(
        Data::test(None).run(&db)?,
        [(false, true, false, None, Some(true))]
    );
    Ok(())
}
