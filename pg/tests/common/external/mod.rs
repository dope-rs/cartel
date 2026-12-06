use crate::common::{Runtime, env, port::Queries};
use cartel_pg::{api, port::ready::RoundRobin, reply, schema};
use dope::core::executor::{drive, task::Fiber};
use runtime::Limits;
use seed::{ROWS, SCHEMA};
use std::{iter, num::NonZero};
mod observer;
pub use observer::Observer;

pub mod own;

mod seed;

pub mod reports;
pub mod row;
pub mod user;

pub struct Db;

impl schema::QuerySet for Db {
    type Groups = (
        user::Lookup,
        (
            user::Write,
            (reports::Aggregate, (row::Copy, (row::AllTypes, ()))),
        ),
    );
    const PREPARE: schema::Prepare<'_, Self> = schema::Prepare::fixed::<
        { schema::Prepare::<Self>::size() },
        { schema::Prepare::<Self>::QUERIES },
    >();
}

pub mod runtime;

impl Db {
    pub fn seed<'app, 'port: 'app, 'd: 'port>(
        client: api::Client<'app, 'port, 'd, (Self, RoundRobin)>,
    ) -> impl Fiber<'d, Output = Result<(), reply::Error<'d>>> {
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
    #[track_caller]
    pub fn run(
        values: [Option<std::ffi::OsString>; 6],
        limits: Limits,
        f: impl for<'app, 'life, 'port, 'd> FnOnce(
            &mut Runtime<'app, 'life, 'port, 'd, (Db, RoundRobin)>,
            api::Client<'app, 'port, 'd, (Db, RoundRobin)>,
        ) -> Result<(), drive::Error>,
    ) {
        let input = env::Env::try_load(values).expect("PostgreSQL fixture environment");
        let config = input.try_config().expect("PostgreSQL fixture credentials");
        let boot = input.try_config().expect("PostgreSQL fixture credentials");
        let name = format!(
            "cartel_pg_test_{}",
            runtime::try_suffix().expect("PostgreSQL fixture suffix")
        );
        let address = input.address();
        Limits::new(NonZero::<usize>::MIN)
            .run::<Queries>(
                "PostgreSQL fixture",
                address,
                boot,
                name.clone(),
                false,
                |rt, client| {
                    rt.drive(client.wait_ready())??;
                    let create = format!("CREATE SCHEMA {name}");
                    rt.drive(dope_fiber::fiber!('_ => async move {
                for sql in iter::once(create.as_str()).chain(SCHEMA.iter().chain(ROWS).copied()) {
                    client.command(sql).await?;
                }
                Ok::<(), reply::Error<'_>>(())
            }))??;
                    Ok(())
                },
            )
            .assert_ok();
        limits
            .run::<Db>(
                "PostgreSQL fixture",
                address,
                config,
                name,
                true,
                |rt, client| {
                    rt.drive(client.wait_ready())??;
                    f(rt, client).map_err(runtime::Operation::from)
                },
            )
            .assert_ok();
    }
}
