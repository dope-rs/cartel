use cartel_pg::{Binary, Date, Range, Timestamp, Uuid};

pub(super) const SETUP: &[&str] = &["CREATE TABLE cartel_pg_types (
        id BIGINT PRIMARY KEY,
        v_i16 SMALLINT NOT NULL,
        v_i32 INTEGER NOT NULL,
        v_i64 BIGINT NOT NULL,
        v_f32 REAL NOT NULL,
        v_f64 DOUBLE PRECISION NOT NULL,
        v_bool BOOLEAN NOT NULL,
        v_string TEXT NOT NULL,
        v_bytes BYTEA NOT NULL,
        v_uuid UUID NOT NULL,
        v_ts TIMESTAMP NOT NULL,
        v_date DATE NOT NULL,
        v_ltree LTREE NOT NULL,
        o_i32 INTEGER,
        o_i64 BIGINT,
        o_bool BOOLEAN,
        o_string TEXT,
        o_bytes BYTEA,
        o_uuid UUID,
        arr_i32 INTEGER[] NOT NULL,
        arr_i64 BIGINT[] NOT NULL,
        arr_str TEXT[] NOT NULL,
        narrow INT4RANGE NOT NULL DEFAULT 'empty',
        wide INT8RANGE NOT NULL DEFAULT 'empty'
     )"];

type Ltree = str;

cartel_pg::pg_database! {
    #[model]
    pub use crate::common::types::Nullable as r#Optional;

    #[catalog]
    pub struct AllTypes;

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct r#Numbers {
        pub id: i64,
        pub v_i16: i16,
        pub v_i32: i32,
        pub v_i64: i64,
        pub v_f32: f32,
        pub v_f64: f64,
        pub v_bool: bool,
        pub v_string: String,
    }

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct Payload {
        pub id: i64,
        pub v_bytes: Vec<u8>,
        pub v_uuid: Uuid,
        pub v_ts: Timestamp,
        pub v_date: Date,
        pub v_ltree: cartel_pg::Ltree,
    }

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct Arrays {
        pub id: i64,
        pub arr_i32: Vec<i32>,
        pub arr_i64: Vec<i64>,
        pub arr_str: Vec<String>,
    }

    #[table("cartel_pg_types")]
    pub struct Ranges {
        pub id: i64,
        pub narrow: Range<i32>,
        pub wide: Range<i64>,
    }

    impl r#AllTypes {
        pub fn ranges(id: i64, narrow: Range<i32>, wide: Range<i64>) -> (Range<i32>, Range<i64>) {
            Ranges::filter(|row| row.id == id).update(|row| {
                row.narrow = narrow;
                row.wide = wide;
            }).returning(|row| (row.narrow, row.wide)).value()
        }

        pub fn patterns(
            id: i64, prefix: &Ltree, upper: &str,
        ) -> (Option<bool>, Option<bool>, Option<bool>, Option<bool>) {
            Optional::filter(|row| row.id == id).select(|row| (
                row.label.regex_match(prefix), row.label.regex_imatch(upper),
                row.label.not_regex_match(upper), row.label.not_regex_imatch(prefix),
            )).value()
        }

        pub fn paths(
            ancestor: cartel_pg::Ltree<&str>, descendant: cartel_pg::Ltree<&str>, pattern: &str,
        ) -> Vec<(i64, String)> {
            Payload::join::<Numbers>(|row, n| row.id == n.id)
                .filter(|row, n| row.v_ltree.is_descendant_of(ancestor)
                    && row.v_ltree.is_ancestor_of(descendant)
                    && row.v_ltree != ancestor
                    && n.v_string.not_like(pattern) && !n.v_string.not_ilike(pattern))
                .select(|row, _n| (row.id, "$1::text $10")).all()
        }

        pub fn by_id(id: i64) -> ((Numbers, Payload), (Optional, Arrays)) {
            Numbers::join::<r#Payload>(|numbers, payload| numbers.id.eq(payload.id))
                .join::<Optional>(|pair, optional| pair.0.id.eq(optional.id))
                .join::<Arrays>(|triple, arrays| triple.0.0.id.eq(arrays.id))
                .filter(|all| all.0.0.0.id.eq(id))
                .select(|all| ((all.0.0.0, all.0.0.1), (all.0.1, all.1)))
                .value()
        }

        pub fn r#ordered_optional() -> Vec<(Optional, i64)> {
            let lo = Optional::filter(|row| row.id <= 2)
                .select(|r| ((r.id, r.o_i32, r.o_i64, r.o_bool), (r.label, r.o_bytes, r.o_uuid)))
                .cte();
            let hi = Optional::filter(|row| row.id >= 2).cte();
            lo.select(|row| (row, 0_i64 - row.id))
                .union(hi.select(|row| (row, 0_i64 - row.id)))
                .order_by(|row| 0_i64 - row.id).all()
        }

        pub fn search(ints: &[i32], names: &[&str], query: &str) -> Vec<(i64, f32)> {
            Arrays::join::<Numbers>(|a, n| a.id == n.id)
                .filter(|a, n| a.arr_i32.pg_overlaps(ints) && a.arr_str.pg_contains(names)
                    && to_tsvector(n.v_string).fts_match(to_tsquery(query)))
                .select(|a, n| (a.id, ts_rank(to_tsvector(n.v_string), plainto_tsquery::<&str>(query))))
                .all()
        }

        pub fn sizes(id: i64, values: &[i32], dimension: i32) -> (Option<i32>, i32, Option<i32>, i32) {
            Arrays::filter(|a| a.id == id)
                .select(|a| (array_length(a.arr_i32, dimension), cardinality(a.arr_str),
                             array_length(values, dimension), cardinality(values))).value()
        }

        #[query(value)]
        pub fn arrays(
            ints: &[i32],
            longs: &[i64],
            strings: &[&str],
        ) -> (Vec<i32>, (Vec<i64>, Vec<String>)) {
            (
                "SELECT $3::int4[], $1::int8[], $2::text[] WHERE $3 = $4",
                (longs, strings, r#ints, ints),
            )
        }

        #[query(command)]
        pub fn set_values(id: i64, v_i16: i16, v_i32: i32, v_i64: i64, v_bool: bool,
            v_f32: f32, v_f64: f64, text: &str, bytes: Vec<u8>, oid: Option<Binary<26, [u8; 4]>>) {
            (
                "UPDATE cartel_pg_types SET v_i16=$2, v_i32=$3, v_i64=$4, v_bool=$5,
                 v_f32=$6, v_f64=$7, v_string=$8, v_bytes=$9, o_i64=$10::bigint WHERE id=$1",
                (id, v_i16, v_i32, v_i64, v_bool, v_f32, v_f64, text, bytes, oid),
            )
        }

        pub fn set_optional(id: i64, text: Option<&str>, bytes: Option<&[u8]>) {
            Optional::filter(|row| row.id == id).update(|row| {
                row.label = text;
                row.o_bytes = bytes;
            })
        }

        pub fn set_temporal(
            id: i64,
            v_uuid: Uuid,
            v_ts: Timestamp,
            v_date: Date,
            v_ltree: cartel_pg::Ltree,
        ) {
            Payload::filter(|row| row.id == id).update(|row| {
                row.v_uuid = v_uuid;
                row.v_ts = v_ts;
                row.v_date = v_date;
                row.v_ltree = v_ltree;
            })
        }
    }
}
