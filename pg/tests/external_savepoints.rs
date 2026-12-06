use crate::common::external::{
    Db, runtime,
    user::{Aggregate, Lookup, Write},
};
use cartel_pg::api::{Client, results::owned::Convert as _};
use cartel_pg::{
    Identifier,
    api::{
        sql,
        tx::{AccessMode, Isolation, Options},
    },
};
use std::time::Duration;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_close() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                let save = tx
                    .savepoint(Identifier::try_from(&mut String::from("cancel_close")).expect("identifier storage"))
                    .await?;
                drop(save);
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "alice"
                );
                drop(tx);
                Ok(())
            }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn drop_rolls_back() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            {
                let tx = client.begin().await?;
                Write::rename(&tx, 1, "drop-rollback".into())
                    .await?;
            }
            let u = Lookup::by_id(client, 1)
                .await
                .try_own()?;
            ::core::assert_eq!(u.name, "alice");
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn isolation() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        for level in [
            Isolation::ReadCommitted,
            Isolation::RepeatableRead,
            Isolation::Serializable,
        ] {
            let tx = rt.drive(
                Options {
                    isolation: level,
                    ..Options::DEFAULT
                }
                .begin(client),
            )??;
            assert_eq!(rt.drive(Lookup::by_id(&tx, 1))?.try_own()?.id, 1);
            rt.drive(tx.commit())??;
        }
        let options = Options {
            isolation: Isolation::Serializable,
            access_mode: AccessMode::ReadOnly,
            deferrable: true,
            ..Options::DEFAULT
        };
        let tx = rt.drive(options.begin(client))??;
        assert_eq!(rt.drive(Aggregate::count_all(&tx))?.try_own()?, 5);
        rt.drive(tx.commit())??;
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn timeout() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let options = Options {
                timeout: Some(sql::Timeout::new(Duration::from_secs(10)).expect("positive timeout")),
                ..Options::DEFAULT
            };
            let tx = options.begin(client).await?;
            ::core::assert_eq!(
                Aggregate::count_all(&tx)
                    .await
                    .try_own()?,
                5
            );
            tx.commit().await?;
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn savepoint_end() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                Write::rename(&tx, 1, "lvl-0".into())
                    .await?;

                let sp = tx
                    .savepoint(Identifier::try_from(&mut String::from("a\"quoted")).expect("identifier storage"))
                    .await?;
                Write::rename(&sp, 1, "lvl-1".into())
                    .await?;
                sp.release().await?;
                ::core::assert_eq!(
                    Lookup::by_id(&tx, 1)
                        .await
                        .try_own()?
                        .name,
                    "lvl-1"
                );

                let sp2 = tx
                    .savepoint(Identifier::try_from(&mut String::from("b\"quoted")).expect("identifier storage"))
                    .await?;
                Write::rename(&sp2, 1, "lvl-2".into())
                    .await?;
                ::core::assert_eq!(
                    Lookup::by_id(&sp2, 1)
                        .await
                        .try_own()?
                        .name,
                    "lvl-2"
                );
                sp2.rollback().await?;
                ::core::assert_eq!(
                    Lookup::by_id(&tx, 1)
                        .await
                        .try_own()?
                        .name,
                    "lvl-1"
                );

                let mut sp_a = tx
                    .savepoint(Identifier::try_from(&mut String::from("aa")).expect("identifier storage"))
                    .await?;
                Write::rename(&sp_a, 1, "lvl-3a".into())
                    .await?;
                let sp_b = sp_a
                    .savepoint(Identifier::try_from(&mut String::from("bb\"quoted")).expect("identifier storage"))
                    .await?;
                Write::rename(&sp_b, 1, "lvl-3b".into())
                    .await?;
                sp_b.rollback().await?;
                ::core::assert_eq!(
                    Lookup::by_id(&sp_a, 1)
                        .await
                        .try_own()?
                        .name,
                    "lvl-3a"
                );
                sp_a.release().await?;

                tx.commit().await?;
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "lvl-3a"
                );
                Ok(())
            }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn releases_server() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                let save = tx
                    .savepoint(Identifier::try_from(&mut String::from("released_after_rollback")).expect("identifier storage"))
                    .await?;
                save.rollback().await?;

                let error = Client::from(&tx)
                    .command("RELEASE SAVEPOINT \"released_after_rollback\"")
                    .await;
                ::core::assert_eq!(
                    error.as_ref().err().and_then(|error| error.as_server())
                        .map(|error| error.fields().code().as_str()),
                    Some("3B001")
                );
                tx.rollback().await?;
                Ok(())
            }))?
    })
}
