use crate::common::Probe as _;
use crate::common::external::runtime::{Error, Limits, Operation};
use crate::{
    common::external::runtime::try_name,
    common::{external::Db, port::Empty},
};
use cartel_pg::reply;
use common::env::Env;
use dope_fiber::session::Drive as _;
use dope_test::turn;
use std::num::NonZero;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn deferred_commit_fails() -> Result<(), Error> {
    let target = Env::try_load()?.try_target()?;
    Limits::default().try_run::<Empty>("PostgreSQL runtime", target, None, |rt, client| {
        rt.drive((), client.wait_ready())??;
        let conflict = rt.drive((), client.migrate([
            "CREATE TEMP TABLE cartel_pg_deferred (id integer UNIQUE DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO cartel_pg_deferred VALUES (1), (1)",
            "DROP TABLE cartel_pg_deferred",
        ]))?;
        assert!(
            matches!(&conflict, Err(reply::Error::Server(error))
                if error.primary().code.as_str() == "23505"),
            "Sync must report its deferred constraint failure: {:?}", conflict.as_ref().map_err(reply::Error::kind)
        );
        drop(conflict);

        rt.drive((), client.command(""))??;
        rt.drive((), client.command("INSERT INTO cartel_pg_deferred VALUES (1)"))??;
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn failure_stops_retry() -> Result<(), Error> {
    let (address, config) = Env::try_load()?.try_target()?;
    let schema = try_name("cartel_pg_missing_")?;
    Limits::new(NonZero::<usize>::MIN.saturating_add(1)).try_run::<Db>(
        "PostgreSQL runtime",
        (
            address,
            config.try_schema(schema).map_err(Error::Identifier)?,
        ),
        None,
        |rt, client| {
            let ready = turn::TEST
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
    let target = Env::try_load()?.try_target()?;
    let name = try_name("cartel_pg_absent_")?;
    let result = Limits::default().try_run::<Empty>(
        "PostgreSQL runtime",
        target,
        Some(&name),
        |rt, client| {
            rt.drive((), client.wait_ready())??;
            rt.drive(
                (),
                client.migrate(["SET default_transaction_read_only = on", "SELECT 1 / 0"]),
            )??;
            Ok(())
        },
    );
    assert!(
        matches!(&result, Err(Error::Body(Operation::Server { code, .. }, Some(cleanup)))
            if code == b"22012" && matches!(&**cleanup, Operation::Server { code, .. } if code == b"25006")),
        "{result:?}"
    );
    Ok(())
}
