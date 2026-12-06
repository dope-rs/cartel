use cartel_pg::{Date, Timestamp, Uuid};

type Ltree = str;
type NullableText = Option<String>;

cartel_pg::pg_database! {
    pub enum AllTypes {}

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct Numbers {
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
    pub struct Optional {
        pub id: i64,
        pub o_i32: Option<i32>,
        pub o_i64: Option<i64>,
        pub o_bool: Option<bool>,
        pub o_string: NullableText,
        pub o_bytes: Option<Vec<u8>>,
        pub o_uuid: Option<Uuid>,
    }

    #[derive(PartialEq)]
    #[table("cartel_pg_types")]
    pub struct Arrays {
        pub id: i64,
        pub arr_i32: Vec<i32>,
        pub arr_i64: Vec<i64>,
        pub arr_str: Vec<String>,
    }

    pub enum Copy {}

    impl Copy {
        #[query(one)]
        pub fn count_all() -> i64 {
            (
                r#"SELECT COUNT(*) FROM "cartel_pg_copy" AS q0_0 WHERE TRUE"#,
                (),
            )
        }
    }

    impl AllTypes {
        pub fn patterns(
            id: i64, prefix: &Ltree, upper: &str,
        ) -> (Option<bool>, Option<bool>, Option<bool>, Option<bool>) {
            Optional::filter(|row| row.id == id).select(|row| (
                row.o_string.regex_match(prefix), row.o_string.regex_imatch(upper),
                row.o_string.not_regex_match(upper), row.o_string.not_regex_imatch(prefix),
            )).one()
        }

        pub fn paths(
            ancestor: &cartel_pg::Ltree, descendant: &cartel_pg::Ltree, pattern: &str,
        ) -> Vec<(i64, String)> {
            Payload::join::<Numbers>(|row, n| row.id == n.id)
                .filter(|row, n| row.v_ltree.is_descendant_of(ancestor)
                    && row.v_ltree.is_ancestor_of(descendant)
                    && row.v_ltree != ancestor
                    && n.v_string.not_like(pattern) && !n.v_string.not_ilike(pattern))
                .select(|row, _n| (row.id, "$1::text $10")).all()
        }

        pub fn by_id(id: i64) -> ((Numbers, Payload), (Optional, Arrays)) {
            Numbers::join::<Payload>(|numbers, payload| numbers.id.eq(payload.id))
                .join::<Optional>(|pair, optional| pair.0.id.eq(optional.id))
                .join::<Arrays>(|triple, arrays| triple.0.0.id.eq(arrays.id))
                .filter(|all| all.0.0.0.id.eq(id))
                .select(|all| ((all.0.0.0, all.0.0.1), (all.0.1, all.1)))
                .one()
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
                             array_length(values, dimension), cardinality(values))).one()
        }

        #[query(one)]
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
        pub fn set_ints(id: i64, v_i16: i16, v_i32: i32, v_i64: i64, v_bool: bool) {
            (
                r#"UPDATE "cartel_pg_types" AS q0_0 SET "v_i16" = $2, "v_i32" = $3, "v_i64" = $4, "v_bool" = $5 WHERE q0_0."id" = $1"#,
                (id, v_i16, v_i32, v_i64, v_bool),
            )
        }

        #[query(command)]
        pub fn set_scalars(id: i64, v_f32: f32, v_f64: f64, v_string: &str) {
            (
                r#"UPDATE "cartel_pg_types" AS q0_0 SET "v_f32" = $2, "v_f64" = $3, "v_string" = $4 WHERE q0_0."id" = $1"#,
                (id, v_f32, v_f64, v_string),
            )
        }

        #[query(command)]
        pub fn set_bytes(id: i64, v_bytes: Vec<u8>) {
            (
                r#"UPDATE "cartel_pg_types" AS q0_0 SET "v_bytes" = $2 WHERE q0_0."id" = $1"#,
                (id, v_bytes),
            )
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
