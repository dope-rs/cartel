pub mod common;

use pg::Query as _;

#[derive(pg::Table)]
#[table("data")]
pub struct Data {
    n: i32,
    s: String,
    a: Vec<Option<i32>>,
    j: pg::Jsonb<String>,
    note: Option<String>,
}

#[pg::queries]
impl Data {
    pub fn largest() -> Vec<Option<Vec<Option<i32>>>> {
        Self::select(|d| max(d.a))
    }

    pub fn math() -> Vec<(i32, f64, f64, f64, f64, f64)> {
        Self::select(|d| {
            (
                abs((d.n - 1) * 2 / 3),
                ceil(d.n),
                floor(d.n),
                power(d.n, 2),
                round(d.n),
                sqrt(d.n),
            )
        })
    }

    pub fn ints() -> Vec<(i32, i64, Option<i32>, Option<i32>, i32, bool)> {
        Self::select(|d| {
            (
                least(d.n + 1, greatest(d.n, 3)),
                cast::<i64>(d.n % 2),
                d.a[1],
                array_length(d.a, 1),
                cardinality(d.a),
                d.a.contains([d.n]),
            )
        })
    }

    pub fn words() -> Vec<(String, String, String, i32, i32, i32)> {
        Self::select(|d| {
            (
                lower(d.s),
                upper(d.s),
                trim(d.s),
                char_length(d.s),
                length(d.s),
                position(d.s, d.s),
            )
        })
    }

    pub fn edit() -> Vec<(String, String, String, String, Option<Vec<Option<String>>>)> {
        Self::select(|d| {
            (
                concat(d.s, d.s),
                replace(d.s, d.s, d.s),
                regexp_replace(d.s, d.s, d.s),
                substring(d.s, 1, 2),
                regexp_match(d.s, d.s),
            )
        })
    }

    pub fn pattern() -> Vec<(bool, bool, bool, bool)> {
        Self::select(|d| {
            (
                d.s.like(d.s),
                d.s.ilike(d.s),
                !d.s.like(d.s),
                !d.s.ilike(d.s),
            )
        })
    }

    pub fn regex() -> Vec<(bool, bool, bool, bool)> {
        Self::select(|d| {
            (
                d.s.regexp(d.s),
                d.s.iregexp(d.s),
                !d.s.regexp(d.s),
                !d.s.iregexp(d.s),
            )
        })
    }

    pub fn search() -> Vec<(bool, bool, bool, f32)> {
        Self::select(|d| {
            (
                d.s.matches(to_tsquery(d.s)),
                d.s.matches(phraseto_tsquery(d.s)),
                d.s.matches(plainto_tsquery(d.s)),
                ts_rank(to_tsvector(d.s), websearch_to_tsquery(d.s)),
            )
        })
    }

    pub fn access() -> Vec<(
        Option<pg::Jsonb<String>>,
        Option<pg::Jsonb<String>>,
        Option<String>,
        String,
        bool,
    )> {
        Self::select(|d| {
            (
                d.j["k"],
                d.j.json_path([d.s]),
                d.j.text(d.s),
                coalesce(d.j.text_path([d.s]), d.s),
                d.a.overlaps(d.a),
            )
        })
    }

    pub fn dates() -> Vec<(pg::Date, pg::Timestamptz, pg::Timestamptz, Option<f64>, f64)> {
        Self::select(|d| {
            (
                current_date(),
                current_timestamp(),
                date_trunc("day", now() + interval("5 seconds")),
                date_part("hour", current_time()),
                date_part("year", age(current_date(), current_date())),
            )
        })
    }

    pub fn clock(t: pg::Time) -> Vec<(pg::Time, Option<f64>)> {
        Self::select(|d| {
            (
                t + interval("1 hour"),
                date_part("hour", date_trunc("hour", t)),
            )
        })
    }

    pub fn sorted(s: Option<String>) -> Vec<(i32, String, bool, i64, Option<String>)> {
        Self::select(|d| {
            (
                d.n,
                concat(d.note, "!"),
                d.note.is_not_distinct_from(s),
                rank().over(order_by(d.note.desc())),
                d.j.text("missing"),
            )
        })
        .order_by(|d| (d.note, d.n))
    }

    pub fn total() -> Vec<(i64, i64, i64, Option<i64>, Option<i32>, Option<f64>)> {
        Self::select(|d| {
            (
                count(),
                count(distinct(d.note)),
                count(d.n).filter(d.n > 1),
                sum(d.n),
                min(d.n),
                avg(ceil(d.n)),
            )
        })
    }

    pub fn arrays(ids: &[i32]) -> Vec<(bool, bool)> {
        Self::select(|d| (d.n == any(ids), d.n != all(ids)))
    }

    pub fn groups() -> Vec<(Option<String>, i64, Option<i32>, Option<i32>)> {
        Self::select(|d| {
            (
                d.note,
                dense_rank().over(order_by(d.note.asc().nulls_first())),
                lag(max(d.n)).over(order_by(d.note.desc().nulls_last())),
                lead(min(d.n), 1).over(order_by(d.note)),
            )
        })
        .group_by(|d| d.note)
        .having(|d| count() > 1)
    }

    pub fn test(n: Option<i32>) -> Vec<(bool, bool, bool, Option<bool>)> {
        Self::select(|d| {
            (
                d.note.is_not_null(),
                d.n.is_distinct_from(n),
                (!(d.n == n)).is_true(),
                d.n == Self::select(|x| max(x.n)),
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
}

#[test]
fn queries() {
    assert_eq!(
        data::Largest::SQL,
        r#"SELECT MAX(q0."a") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Math::SQL,
        r#"SELECT abs((((q0."n" - 1) * 2) / 3)),ceil(q0."n"),floor(q0."n"),power(q0."n",2),round(q0."n"),sqrt(q0."n") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Ints::SQL,
        r#"SELECT least((q0."n" + 1),greatest(q0."n",3)),CAST((q0."n" % 2) AS bigint),(q0."a")[1],array_length(q0."a",1),cardinality(q0."a"),(q0."a" @> ARRAY[q0."n"]) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Words::SQL,
        r#"SELECT lower(q0."s"),upper(q0."s"),trim(q0."s"),char_length(q0."s"),length(q0."s"),POSITION(q0."s" IN q0."s") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Edit::SQL,
        r#"SELECT concat(q0."s",q0."s"),replace(q0."s",q0."s",q0."s"),regexp_replace(q0."s",q0."s",q0."s"),substring(q0."s",1,2),regexp_match(q0."s",q0."s") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Pattern::SQL,
        r#"SELECT (q0."s" LIKE q0."s"),(q0."s" ILIKE q0."s"),(NOT (q0."s" LIKE q0."s")),(NOT (q0."s" ILIKE q0."s")) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Regex::SQL,
        r#"SELECT (q0."s" ~ q0."s"),(q0."s" ~* q0."s"),(NOT (q0."s" ~ q0."s")),(NOT (q0."s" ~* q0."s")) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Search::SQL,
        r#"SELECT (q0."s" @@ to_tsquery(q0."s")),(q0."s" @@ phraseto_tsquery(q0."s")),(q0."s" @@ plainto_tsquery(q0."s")),ts_rank(to_tsvector(q0."s"),websearch_to_tsquery(q0."s")) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Access::SQL,
        r#"SELECT (q0."j" -> 'k'),(q0."j" #> ARRAY[q0."s"]),(q0."j" ->> q0."s"),coalesce((q0."j" #>> ARRAY[q0."s"]),q0."s"),(q0."a" && q0."a") FROM "data" AS q0"#
    );
    assert_eq!(
        data::Dates::SQL,
        r#"SELECT CURRENT_DATE,CURRENT_TIMESTAMP,date_trunc(E'day'::text,(now() + INTERVAL '5 seconds')),date_part(E'hour'::text,CURRENT_TIME),date_part(E'year'::text,age(CURRENT_DATE,CURRENT_DATE)) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Sorted::SQL,
        r#"SELECT q0."n",concat(q0."note",E'!'::text),(q0."note" IS NOT DISTINCT FROM $1),RANK() OVER (ORDER BY q0."note" DESC),(q0."j" ->> 'missing') FROM "data" AS q0 ORDER BY q0."note",q0."n""#
    );
    assert_eq!(
        data::Total::SQL,
        r#"SELECT COUNT(*),COUNT(DISTINCT q0."note"),COUNT(q0."n") FILTER (WHERE (q0."n" > 1)),SUM(q0."n"),MIN(q0."n"),AVG(ceil(q0."n")) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Arrays::SQL,
        r#"SELECT (q0."n" = ANY($1)),(q0."n" <> ALL($1)) FROM "data" AS q0"#
    );
    assert_eq!(
        data::Groups::SQL,
        r#"SELECT q0."note",DENSE_RANK() OVER (ORDER BY q0."note" ASC NULLS FIRST),LAG(MAX(q0."n")) OVER (ORDER BY q0."note" DESC NULLS LAST),LEAD(MIN(q0."n"),1) OVER (ORDER BY q0."note") FROM "data" AS q0 GROUP BY q0."note" HAVING COUNT(*) > 1::int8"#
    );
    assert_eq!(
        data::Test::SQL,
        r#"SELECT (q0."note" IS NOT NULL),(q0."n" IS DISTINCT FROM $1),((NOT (q0."n" = $1)) IS TRUE),(q0."n" = (SELECT MAX(q1."n") FROM "data" AS q1)) FROM "data" AS q0 WHERE (((((($1 IS NULL) OR (q0."n" = $1)) AND (NOT ((q0."n" < 0) IS TRUE))) AND ((q0."n" <> 1) IS FALSE)) AND (q0."n" IN (SELECT q1."n" FROM "data" AS q1))) AND EXISTS (SELECT q1."n" FROM "data" AS q1))"#
    );
}

struct Real;

#[dope_fiber::service]
impl Real {
    async fn serve(&mut self, db: pg::Database<Data>) -> Result<(), pg::Error> {
        assert_eq!(
            Data::sorted(None).run(db).await?,
            [
                (2, "x!".into(), false, 2, None),
                (3, "x!".into(), false, 2, None),
                (1, "!".into(), true, 1, None),
            ]
        );
        assert_eq!(
            Data::clock(pg::Time(82_800_000_001)).run(db).await?,
            [(pg::Time(1), Some(23.0)); 3]
        );
        assert_eq!(
            Data::total().run(db).await?,
            [(3, 1, 2, Some(6), Some(1), Some(2.0))]
        );
        assert_eq!(Data::arrays(&[]).run(db).await?, [(false, true); 3]);
        assert_eq!(
            Data::test(None).run(db).await?,
            [(false, true, false, Some(false))]
        );
        Ok(())
    }
}

#[test]
fn answers() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE data(n int,s text,a int[],j jsonb DEFAULT '{}',note text);
         INSERT INTO data(n,note) VALUES(1,NULL),(2,'x'),(3,'x')",
    )?;
    server.config().run(Real).expect("worker")?;
    Ok(())
}
