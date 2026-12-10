use crate::common::external::{
    runtime::{self, Limits},
    user::{Aggregate, Lookup, Write},
};
use crate::common::{env::Env, external::Db, port::Empty};
use cartel_pg::api::{
    Client,
    results::owned::Convert as _,
    sql,
    tx::{AccessMode, Isolation, Options},
};
use std::time::Duration;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn drop_rolls_back() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive(
            (),
            dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                drop(tx.savepoint("cancel_close").await?);
                Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;
                drop(tx);
                {
                    let tx = client.begin().await?;
                    Write::rename(&tx, 1, "drop-rollback".into())
                        .await?;
                }
                Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;
                Ok(())
            }),
        )?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn transaction_options() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            for isolation in [
                Isolation::ReadCommitted,
                Isolation::RepeatableRead,
                Isolation::Serializable,
            ] {
                let options = Options { isolation, ..Options::DEFAULT };
                let tx = options.begin(client).await?;
                let row = Lookup::by_id(&tx, 1).await?;
                assert_eq!(row.decode().map_err(runtime::Operation::Decode)?.id, 1);
                tx.commit().await?;
            }
            let read_only = Options {
                isolation: Isolation::Serializable,
                access_mode: AccessMode::ReadOnly,
                deferrable: true,
                ..Options::DEFAULT
            };
            let timeout = Options {
                timeout: Some(sql::Timeout::new(Duration::from_secs(10)).expect("positive timeout")),
                ..Options::DEFAULT
            };
            for options in [read_only, timeout] {
                let tx = options.begin(client).await?;
                assert_eq!(Aggregate::count_all(&tx).await.try_own()?, 5);
                tx.commit().await?;
            }
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn savepoint_end() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive(
            (),
            dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                ::core::assert!(matches!(tx.savepoint("a\0b").await,
                    Err(cartel_pg::reply::Error::Driver(cartel_pg::Error::Identifier(
                        cartel_pg::ParseError::Nul { position: 1 })))));
                Write::rename(&tx, 1, "lvl-0".into())
                    .await?;

                let sp = tx.savepoint("a\"quoted").await?;
                Write::rename(&sp, 1, "lvl-1".into())
                    .await?;
                sp.release().await?;
                Lookup::assert_name(Lookup::by_id(&tx, 1).await, "lvl-1")?;

                let sp2 = tx.savepoint("b\"quoted").await?;
                Write::rename(&sp2, 1, "lvl-2".into())
                    .await?;
                Lookup::assert_name(Lookup::by_id(&sp2, 1).await, "lvl-2")?;
                sp2.rollback().await?;
                Lookup::assert_name(Lookup::by_id(&tx, 1).await, "lvl-1")?;

                let mut sp_a = tx.savepoint("aa").await?;
                Write::rename(&sp_a, 1, "lvl-3a".into())
                    .await?;
                let sp_b = sp_a.savepoint("bb\"quoted").await?;
                Write::rename(&sp_b, 1, "lvl-3b".into())
                    .await?;
                sp_b.rollback().await?;
                Lookup::assert_name(Lookup::by_id(&sp_a, 1).await, "lvl-3a")?;
                sp_a.release().await?;

                tx.commit().await?;
                Lookup::assert_name(Lookup::by_id(client, 1).await, "lvl-3a")?;
                Ok(())
            }),
        )?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn releases_server() -> Result<(), runtime::Error> {
    let target = Env::try_load()?.try_target()?;
    Limits::default().try_run::<Empty>("PostgreSQL runtime", target, None, |rt, client| {
        rt.drive(
            (),
            dope_fiber::fiber!('_ => async move {
                client.wait_ready().await?;
                let mut tx = client.begin().await?;
                let save = tx.savepoint("released_after_rollback").await?;
                save.rollback().await?;

                let error = Client::from(&tx)
                    .command("RELEASE SAVEPOINT \"released_after_rollback\"")
                    .await;
                ::core::assert_eq!(
                    error.as_ref().err().and_then(|error| error.as_server())
                        .map(|error| error.primary().code.as_str()),
                    Some("3B001")
                );
                tx.rollback().await?;
                Ok(())
            }),
        )?
    })
}
