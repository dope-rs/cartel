use cartel_pg::{Date, Timestamp, Uuid};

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
        pub o_string: Option<String>,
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
        pub fn by_id(id: i64) -> ((Numbers, Payload), (Optional, Arrays)) {
            Numbers::join::<Payload>(|numbers, payload| numbers.id.eq(payload.id))
                .join::<Optional>(|pair, optional| pair.0.id.eq(optional.id))
                .join::<Arrays>(|triple, arrays| triple.0.0.id.eq(arrays.id))
                .filter(|all| all.0.0.0.id.eq(id))
                .select(|all| ((all.0.0.0, all.0.0.1), (all.0.1, all.1)))
                .one()
        }

        #[query(one)]
        pub fn arrays(
            ints: &[i32],
            longs: &[i64],
            strings: &[&str],
        ) -> (Vec<i32>, (Vec<i64>, Vec<String>)) {
            (
                "SELECT $3::int4[], $1::int8[], $2::text[]",
                (longs, strings, ints),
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

        #[query(command)]
        pub fn set_temporal(
            id: i64,
            v_uuid: Uuid,
            v_ts: Timestamp,
            v_date: Date,
            v_ltree: cartel_pg::Ltree,
        ) {
            (
                r#"UPDATE "cartel_pg_types" AS q0_0 SET "v_uuid" = $2, "v_ts" = $3, "v_date" = $4, "v_ltree" = $5::ltree WHERE q0_0."id" = $1"#,
                (id, v_uuid, v_ts, v_date, v_ltree),
            )
        }
    }
}
