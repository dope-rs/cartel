use crate::common::external::runtime::{Error, Limits, Operation};
use crate::{
    common::external::runtime::try_suffix,
    common::{external::Db, port::Queries},
};
use common::env::Env;
use dope_test::fibers;
use std::num::NonZero;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn deferred_commit_fails() -> Result<(), Error> {
    let input = Env::try_load()?;
    Limits::default().try_run::<Queries>("PostgreSQL runtime", input.address(), input.try_config()?, "public", false, |rt, client| {
        rt.drive(client.wait_ready())??;
        rt.drive(client.command(
            "CREATE TEMP TABLE cartel_pg_deferred (id integer UNIQUE DEFERRABLE INITIALLY DEFERRED)",
        ))??;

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

        rt.drive(client.command(
            "INSERT INTO cartel_pg_deferred VALUES (1)",
        ))??;
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn failure_stops_retry() -> Result<(), Error> {
    let input = Env::try_load()?;
    let schema = format!("cartel_pg_missing_{}", try_suffix()?);
    Limits::new(NonZero::<usize>::MIN.saturating_add(1)).try_run::<Db>(
        "PostgreSQL runtime",
        input.address(),
        input.try_config()?,
        &schema,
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
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn body_and_cleanup_fail() -> Result<(), Error> {
    let input = Env::try_load()?;
    let name = format!("cartel_pg_absent_{}", try_suffix()?);
    let result = Limits::default().try_run::<Queries>(
        "PostgreSQL runtime",
        input.address(),
        input.try_config()?,
        &name,
        true,
        |rt, client| {
            rt.drive(client.wait_ready())??;
            rt.drive(client.command("SET default_transaction_read_only = on"))??;
            rt.drive(client.command("SELECT 1 / 0"))??;
            Ok(())
        },
    );
    assert!(
        matches!(&result, Err(Error::Body(Operation::Reply(body), Some(cleanup)))
            if body.contains("22012") && matches!(&**cleanup, Operation::Reply(reply) if reply.contains("25006"))),
        "{result:?}"
    );
    Ok(())
}
