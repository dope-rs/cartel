use super::Limits;
use crate::common::topology::Host;
use crate::common::{
    env,
    external::{
        Db,
        seed::{ROWS, SCHEMA},
    },
    port::{Queries, Reply},
};
use cartel_pg::{api, port::ready::RoundRobin};
use dope::core::executor::{drive, session};
use dope::core::random::Seed;
use dope_test::reclaim::Reports;
use std::{ffi::OsString, iter, num::NonZero};

pub fn run(
    values: [Option<OsString>; 6],
    limits: Limits,
    f: impl for<'app, 'life, 'port, 'w, 'd> FnOnce(
        &mut session::App<'app, 'life, 'd, Host<'port, 'w, 'd, (Db, RoundRobin)>, Reports<1>>,
        api::Client<'app, 'port, 'd, (Db, RoundRobin)>,
    ) -> Result<(), drive::Error>,
) {
    let input = env::Env::try_load(values).expect("PostgreSQL environment");
    let config = input.try_config().expect("PostgreSQL config");
    let boot = input.try_config().expect("PostgreSQL seed config");
    let name = format!("cartel_pg_test_{}", try_suffix().expect("fixture suffix"));
    let address = input.address();
    super::run::<Queries>(
        address,
        boot,
        Limits::new(NonZero::<usize>::MIN),
        name.clone(),
        false,
        |rt, client| {
            rt.drive(client.wait_ready())?
                .as_ref()
                .map_err(Reply::from)
                .expect("PostgreSQL ready");
            let create = format!("CREATE SCHEMA {name}");
            rt.drive(dope_fiber::fiber!('_ => async move {
                for sql in iter::once(create.as_str()).chain(SCHEMA.iter().chain(ROWS).copied()) {
                    let result = client.command(sql).await;
                    assert!(result.is_ok(), "{sql}: {:?}", result.as_ref().err().map(Reply::from));
                }
            }))
        },
    )
    .expect("seed PostgreSQL schema");
    super::run::<Db>(address, config, limits, name, true, |rt, client| {
        rt.drive(client.wait_ready())?
            .as_ref()
            .map_err(Reply::from)
            .expect("PostgreSQL ready");
        f(rt, client)
    })
    .expect("PostgreSQL runtime");
}

pub fn try_suffix() -> Result<String, env::Error> {
    let seed = Seed::acquire().map_err(env::Error::Entropy)?;
    let [first, second] = *seed.as_ref();
    Ok(format!("{first:016x}{second:016x}"))
}
