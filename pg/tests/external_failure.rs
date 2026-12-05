use crate::common::external::runtime::{Drive, Limits, Operation};
use crate::{
    common::external::runtime::try_suffix,
    common::{external::Db, port::Queries},
};
use common::env::{self, Env};
use common::topology::diagnostic;
use dope::core::client::provider;
use dope_test::fibers;
use std::env::var_os;
use std::num::NonZero;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn deferred_commit_fails() {
    let input = Env::try_load(env::NAMES.map(var_os)).expect("PostgreSQL environment");
    Limits::new(NonZero::<usize>::MIN).try_run::<Queries>(input.address(),input.try_config().expect("PostgreSQL credentials"),"public".to_owned(),false,|rt, client| {
        let ready = rt.drive(client.wait_ready())?;
        assert!(
            ready.is_ok(),
            "connection ready: {:?}",
            ready.as_ref().err().map(cartel_pg::reply::Error::kind),
        );
        let created = rt.drive(client.command(
            "CREATE TEMP TABLE cartel_pg_deferred (id integer UNIQUE DEFERRABLE INITIALLY DEFERRED)",
        ))?;
        assert!(
            created.is_ok(),
            "temporary table: {:?}",
            created.as_ref().err().map(cartel_pg::reply::Error::kind),
        );

        let conflict = rt.drive(client.command(
            "INSERT INTO cartel_pg_deferred VALUES (1), (1)",
        ))?;
        assert_eq!(
            conflict
                .as_ref()
                .err()
                .and_then(|error| error.as_server())
                .map(|error| error.fields().code().as_str()),
            Some("23505"),
            "Sync must report its deferred constraint failure: {:?}",
            conflict.as_ref().err().map(cartel_pg::reply::Error::kind),
        );
        drop(conflict);

        let reused = rt.drive(client.command(
            "INSERT INTO cartel_pg_deferred VALUES (1)",
        ))?;
        assert!(
            reused.is_ok(),
            "the same session remains usable: {:?}",
            reused.as_ref().err().map(cartel_pg::reply::Error::kind),
        );
        Ok(())
    }).map_err(diagnostic).expect("PostgreSQL runtime");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn failure_stops_retry() {
    let input = Env::try_load(env::NAMES.map(var_os)).expect("PostgreSQL environment");
    let schema = ::std::format!(
        "cartel_pg_missing_{}",
        try_suffix().expect("fixture suffix")
    );
    Limits::new(NonZero::<usize>::MIN.saturating_add(1))
        .try_run::<Db>(
            input.address(),
            input.try_config().expect("PostgreSQL credentials"),
            schema,
            false,
            |rt, client| {
                let ready = fibers::TEST
                    .try_run(rt, client.wait_ready())
                    .expect("PostgreSQL startup driver");
                assert!(
                    client.is_failed(),
                    "pool with missing schema must reach is_failed(): {:?}",
                    ready.as_ref().err().map(common::port::Reply::from),
                );
                Ok(())
            },
        )
        .map_err(diagnostic)
        .expect("PostgreSQL runtime");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn body_and_cleanup_fail() {
    let input = Env::try_load(env::NAMES.map(var_os)).expect("PostgreSQL environment");
    let name = format!("cartel_pg_absent_{}", try_suffix().expect("fixture suffix"));
    let error = Limits::default()
        .try_run::<Queries>(
            input.address(),
            input.try_config().expect("PostgreSQL credentials"),
            name,
            true,
            |rt, client| {
                rt.drive(client.wait_ready())??;
                rt.drive(client.command("SET default_transaction_read_only = on"))??;
                rt.drive(client.command("SELECT 1 / 0"))??;
                Ok(())
            },
        )
        .err()
        .expect("query and schema cleanup fail");
    assert!(
        matches!(&error, provider::Error::Output(Drive {
            body: Err(Operation::Reply(body)),
            cleanup: Err(Operation::Reply(cleanup)),
        }) if body.contains("22012") && cleanup.contains("25006")),
        "{:?}",
        error.cause()
    );
}
