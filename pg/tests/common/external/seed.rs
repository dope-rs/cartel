use crate::common::external::Db;
use cartel_pg::{port::ready::RoundRobin, reply};
use dope::core::executor::task as abi;
pub(super) const SCHEMA: &[&str] = &[
    "CREATE TABLE cartel_pg_users (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL,
        age INTEGER NOT NULL,
        score DOUBLE PRECISION NOT NULL,
        active BOOLEAN NOT NULL,
        nickname TEXT,
        avatar BYTEA
     )",
    "CREATE TABLE cartel_pg_types (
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
        arr_str TEXT[] NOT NULL
     )",
    "CREATE TABLE cartel_pg_copy (
        id BIGINT PRIMARY KEY,
        label TEXT NOT NULL
     )",
];

pub(super) const ROWS: &[&str] = &[
    "INSERT INTO cartel_pg_users (id, name, age, score, active, nickname, avatar) VALUES
        (1, 'alice', 30, 9.5, TRUE, 'al',  NULL),
        (2, 'bob',   25, 7.0, TRUE, NULL,  NULL),
        (3, 'carol', 40, 8.2, FALSE,'caz', E'\\\\xcafe'),
        (4, 'dave',  22, 6.1, TRUE, NULL,  E'\\\\xdeadbeef'),
        (5, '한국어 √',29,5.0,TRUE,'한',   NULL)",
];

pub fn seed_types<'app, 'port: 'app, 'd: 'port>(
    client: cartel_pg::api::Client<'app, 'port, 'd, (Db, RoundRobin)>,
) -> impl abi::Fiber<'d, Output = Result<(), reply::Error<'d>>> {
    client.command(
        "INSERT INTO cartel_pg_types
            (id, v_i16, v_i32, v_i64, v_f32, v_f64, v_bool, v_string, v_bytes,
             v_uuid, v_ts, v_date, v_ltree,
             arr_i32, arr_i64, arr_str)
         VALUES
            (42, 0, 0, 0, 0.0, 0.0, TRUE, 'init', E'\\\\x00',
             '11111111-1111-1111-1111-111111111111'::uuid,
             NOW(), CURRENT_DATE, 'root'::ltree,
             ARRAY[]::int4[], ARRAY[]::int8[], ARRAY[]::text[])",
    )
}
