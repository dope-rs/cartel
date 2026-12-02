mod observer;
pub use observer::Observer;

pub mod own;

mod seed;
pub use seed::seed_types;

#[cartel_pg::database]
mod declarations {
    pub mod user {
        #[table("cartel_pg_users")]
        #[derive(PartialEq)]
        pub struct User {
            pub id: i64,
            pub name: String,
            pub age: i32,
            pub score: f64,
            pub active: bool,
            pub nickname: Option<String>,
            pub avatar: Option<Vec<u8>>,
        }

        type UserAlias = User;

        pub enum Lookup {}

        impl Lookup {
            pub fn by_id(id: i64) -> User {
                User::filter(|user| user.id.eq(id)).one()
            }

            pub fn maybe_by_id(id: i64) -> Option<User> {
                User::filter(|user| user.id.eq(id)).first()
            }

            pub fn all_rows() -> Vec<User> {
                User::all()
            }

            pub fn all_stream() -> cartel_pg::Rows<User> {
                User::select(|user| user)
                    .order_by(|user| user.id.asc())
                    .stream()
            }

            pub fn names_min_id(min: i64) -> Vec<String> {
                User::filter(|user| user.id.ge(min))
                    .select(|user| user.name)
                    .order_by(|user| user.id.asc())
                    .all()
            }

            pub fn id_names() -> Vec<(i64, String)> {
                User::select(|user| (user.id, user.name))
                    .order_by(|user| user.id.asc())
                    .all()
            }

            #[query(one)]
            pub fn id_plus_one(id: i64) -> i64 {
                (
                    r#"SELECT (q0_0."id" + 1) FROM "cartel_pg_users" AS q0_0 WHERE q0_0."id" = $1 LIMIT 1"#,
                    (id,),
                )
            }
        }

        pub enum Write {}

        impl User {
            pub fn conflicting() -> [(i64, String, i32, f64, bool); 3] {
                [(101, "group-first"), (1, "duplicate"), (102, "skipped")]
                    .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true))
            }
        }

        impl Write {
            pub fn rename(id: i64, name: String) {
                User::filter(|user| user.id.eq(id)).update(|user| user.name.set(name))
            }

            pub fn add(id: i64, name: String, age: i32, score: f64, active: bool) {
                User::insert(|user| {
                    (
                        user.id.set(id),
                        user.name.set(name),
                        user.age.set(age),
                        user.score.set(score),
                        user.active.set(active),
                    )
                })
            }

            pub fn add_one(id: i64, name: String, age: i32, score: f64, active: bool) -> UserAlias {
                User::insert(|user| {
                    (
                        user.id.set(id),
                        user.name.set(name),
                        user.age.set(age),
                        user.score.set(score),
                        user.active.set(active),
                    )
                })
                .returning(|user| user)
                .one()
            }
        }
    }

    pub mod reports {
        use crate::common::types::UserId;
        use cartel_pg::{
            protocol::{Reason, value::decode::RowReader},
            schema::{Row, desc},
        };

        pub struct Reject;

        impl desc::Validate for Reject {
            const FORMAT: u16 = 0;

            fn validate(types: &mut desc::Types<'_>) -> Result<(), cartel_pg::Error> {
                <i64 as desc::Validate>::validate(types)
            }

            fn validate_values(reader: &mut RowReader<'_>) -> Result<(), cartel_pg::Error> {
                Self::decode(reader)?;
                Ok(())
            }
        }

        impl Row for Reject {
            type Description = Self;
            type View<'row> = Self;

            fn decode<'row>(_: &mut RowReader<'row>) -> Result<Self, cartel_pg::Error> {
                Err(cartel_pg::Error::Protocol(Reason::ColumnNull { column: 0 }))
            }

            fn decode_owned(reader: &mut RowReader<'_>) -> Result<Self, cartel_pg::Error> {
                Self::decode(reader)
            }
        }

        pub enum Aggregate {}

        impl Aggregate {
            #[query(one)]
            pub fn count_all() -> i64 {
                (
                    r#"SELECT COUNT(*) FROM "cartel_pg_users" AS q0_0 WHERE TRUE"#,
                    (),
                )
            }

            #[query(scalar)]
            pub fn sum_doubled(min: i32, limit: i64, offset: i64) -> Option<Option<UserId>> {
                (
                    r#"SELECT SUM((q0_0."age" * 2)) FROM "cartel_pg_users" AS q0_0 WHERE q0_0."age" >= $1 LIMIT $2 OFFSET $3"#,
                    (min, limit, offset),
                )
            }

            #[query(scalar)]
            pub fn reject_id(min: i64) -> Option<Option<Reject>> {
                (
                    r#"SELECT MIN(q0_0."id") FROM "cartel_pg_users" AS q0_0 WHERE q0_0."id" >= $1"#,
                    (min,),
                )
            }
        }
    }

    pub mod row {
        use cartel_pg::{Date, Timestamp, Uuid};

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
}

pub use declarations::{Schema as Db, reports, row, user};

pub mod runtime;
