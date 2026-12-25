//! what the macros write for PostgreSQL where it is not what they write for SQLite

pub mod common;

use pg::Query as _;

#[derive(pg::Table)]
#[table("data")]
pub struct Data {
    pub n: i32,
    pub s: String,
    pub a: Vec<Option<i32>>,
    pub j: pg::Jsonb<String>,
    pub day: pg::Date,
    pub at: pg::Time,
}

type Five<T> = (T, T, T, T, T);

#[pg::queries]
impl Data {
    pub fn reals() -> Vec<Five<f64>> {
        Self::select(|d| (ceil(d.n), floor(d.n), power(d.n, 2), round(d.n), sqrt(d.n)))
    }

    pub fn arrays(ids: &[i32]) -> Vec<(Option<i32>, Option<i32>, i32, (bool, bool, bool, bool))> {
        Self::select(|d| {
            (
                d.a[1],
                array_length(d.a, 1),
                cardinality(d.a),
                d.a.contains([d.n, 1]),
                d.a.overlaps(d.a),
                d.n == any(ids),
                d.n != all(ids),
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
                position(d.s, "x"),
            )
        })
    }

    pub fn edits() -> Vec<(String, String, String, Option<Vec<Option<String>>>)> {
        Self::select(|d| {
            (
                replace(d.s, "a", "b"),
                regexp_replace(d.s, "a", "b"),
                substring(d.s, 1, 2),
                regexp_match(d.s, "a"),
            )
        })
    }

    pub fn finds() -> Vec<(bool, bool, bool, bool)> {
        Self::select(|d| {
            (
                d.s.like("a%"),
                d.s.ilike("a%"),
                d.s.regexp("a"),
                !d.s.iregexp("a"),
            )
        })
    }

    pub fn search() -> Vec<(bool, bool, bool, f32)> {
        Self::select(|d| {
            (
                d.s.matches(to_tsquery("a")),
                d.s.matches(phraseto_tsquery("a")),
                d.s.matches(plainto_tsquery("a")),
                ts_rank(to_tsvector(d.s), websearch_to_tsquery("a")),
            )
        })
    }

    pub fn json() -> Vec<(
        Option<pg::Jsonb<String>>,
        Option<pg::Jsonb<String>>,
        Option<String>,
        Option<String>,
    )> {
        Self::select(|d| {
            (
                d.j["k"],
                d.j.json_path([d.s, "x"]),
                d.j.text("k"),
                d.j.text_path([d.s]),
            )
        })
    }

    pub fn dates() -> Vec<(
        pg::Date,
        pg::Timestamptz,
        pg::Timestamptz,
        Option<f64>,
        (f64, pg::Time),
    )> {
        Self::select(|d| {
            (
                current_date(),
                current_timestamp(),
                date_trunc("day", now() + interval("5 seconds")),
                date_part("hour", current_time()),
                date_part("year", age(d.day, current_date())),
                d.at + interval("1 hour"),
            )
        })
    }

    pub fn values() -> Vec<(String, String, i32, i32, i64)> {
        Self::select(|d| {
            (
                coalesce(d.s, "it's"),
                concat(d.s, "\\"),
                least(d.n, 4) / 2 % 3,
                greatest(4, d.n),
                rank().over(order_by(d.s.desc())),
            )
        })
    }
}

/// the same table, by its clauses
#[derive(pg::Table)]
#[table("data")]
pub struct Part {
    pub n: i32,
    pub s: String,
    pub day: Option<pg::Date>,
}

const CLEAR: &str = "WITH gone AS (DELETE FROM data WHERE n = $1 RETURNING n) SELECT n FROM gone";

#[pg::queries(most = 1 << 20)]
impl Part {
    pub fn first() -> Vec<(i32, String)> {
        Self::select_distinct_on(|d| (d.n, d.s), |d| (d.n, d.s)).order_by(|d| (d.n, d.s, d.day))
    }

    pub fn beside() -> Vec<(i32, i32, Option<i32>)> {
        Self::select(|a, b, c| (a.n, b.n, c.0))
            .join_lateral(Self::select().filter(|x| x.n == a.n).limit(1), |a, b| true)
            .left_join_lateral(Self::select(|x| (x.n, x.s)), |a, b, c| c.0 == a.n)
    }

    pub fn sets() -> Vec<i32> {
        Self::select(|d| d.n).except_all(Self::select(|d| d.n).intersect_all(Self::select(|d| d.n)))
    }

    pub fn lend(n: i32) -> Option<Row<Self>> {
        Self::select()
            .filter(|d| d.n == n)
            .for_update()
            .skip_locked()
    }

    pub fn hold(n: i32) -> Rows<Self> {
        Self::select().filter(|d| d.n == n).for_share().nowait()
    }

    pub fn load(ns: &[i32], texts: &[String]) -> u64 {
        Self::insert(|d| (d.n, d.s), unnest((ns, texts)))
    }

    pub fn change(ns: &[i32], texts: &[String]) -> u64 {
        Self::update(|d, (n, s)| d.s = s)
            .from(unnest((ns, texts)))
            .filter(|d, (n, s)| d.n == n)
    }

    pub fn clean() -> u64 {
        Self::delete().using::<Self>().filter(|a, b| a.n > b.n)
    }

    pub fn moved(n: i32) -> Vec<(i32, String)> {
        let gone = with(
            Self::delete()
                .filter(|d| d.n == n)
                .returning(|d| (d.n, d.s)),
        );
        gone.select(|g| (g.0, g.1))
    }

    pub fn clear(n: i32) -> Stream<i32> {
        CLEAR
    }

    pub fn page(from: i64) -> Vec<i32> {
        Self::select(|d| d.n).order_by(|d| d.day).offset(from)
    }

    pub fn edit(n: i32) -> Option<i32> {
        Self::update(|d| d.s = "a")
            .filter(|d| d.n == n)
            .returning(|d| d.n)
    }

    #[read]
    pub fn own() -> i32 {
        concat!("SELECT ", "pay(1)")
    }
}

/// a literal beside a column of each kind
#[derive(pg::Table)]
#[table("kinds")]
pub struct Kind {
    pub short: i16,
    pub int: i32,
    pub long: i64,
    pub real: f32,
    pub double: f64,
}

#[pg::queries]
impl Kind {
    pub fn all() -> Vec<bool> {
        Self::select(|k| {
            k.short == 1
                && k.int == -2
                && k.long == 3
                && k.long == 3_000_000_000
                && k.real == 0.1
                && k.double == 0.1
                && k.real == 0.0f32
                && 1i16 == k.short
                && k.long == 5i64
        })
    }
}

#[test]
fn texts() {
    use crate::common::check;
    check(
        &[
            (data::Reals::NAME, data::Reals::SQL),
            (data::Arrays::NAME, data::Arrays::SQL),
            (data::Words::NAME, data::Words::SQL),
            (data::Edits::NAME, data::Edits::SQL),
            (data::Finds::NAME, data::Finds::SQL),
            (data::Search::NAME, data::Search::SQL),
            (data::Json::NAME, data::Json::SQL),
            (data::Dates::NAME, data::Dates::SQL),
            (data::Values::NAME, data::Values::SQL),
            (part::First::NAME, part::First::SQL),
            (part::Beside::NAME, part::Beside::SQL),
            (part::Sets::NAME, part::Sets::SQL),
            (part::Lend::NAME, part::Lend::SQL),
            (part::Hold::NAME, part::Hold::SQL),
            (part::Load::NAME, part::Load::SQL),
            (part::Change::NAME, part::Change::SQL),
            (part::Clean::NAME, part::Clean::SQL),
            (part::Moved::NAME, part::Moved::SQL),
            (part::Clear::NAME, part::Clear::SQL),
            (part::Page::NAME, part::Page::SQL),
            (part::Edit::NAME, part::Edit::SQL),
            (part::Own::NAME, part::Own::SQL),
            (kind::All::NAME, kind::All::SQL),
        ],
        include_str!("post.sql"),
    );
}

/// the arrays of one table say how long the first of them is, and a model how long its answers may be
#[test]
fn binds() {
    use pg::{Catalog as _, value::Even};
    let texts = ["a".to_owned()];
    let (ns, (Even(texts, wanted), ())) = Part::load(&[1, 2], &texts).0;
    assert_eq!((ns, texts.len(), wanted), (&[1, 2][..], 1, 2));
    assert_eq!(Part::MOST, 1 << 20);
}
