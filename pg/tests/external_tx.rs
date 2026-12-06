use crate::common::external::runtime::Limits;
use crate::common::external::user::{Lookup, LookupById, Write, WriteAddOne};
use crate::common::external::{Db, runtime};
use cartel_pg::api::Client;
use cartel_pg::{
    Identifier,
    api::results::{group::Outcome, owned::Convert as _},
    port::config,
    reply,
    sql::FinishError,
};
use dope_test::fibers;
use std::convert::Infallible;
use std::mem::MaybeUninit;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn groups_survive_finish() -> Result<(), runtime::Error> {
    use std::num::NonZero;

    Db::try_run(
        Limits {
            groups: Some(config::Groups {
                active: NonZero::<usize>::MIN,
                records: NonZero::new(2).expect("diagnostic records"),
                bytes: NonZero::new(1024).expect("diagnostic bytes"),
            }),
            ..Limits::default()
        },
        |rt, client| {
            let mut read = MaybeUninit::uninit();
            let rows = rt
                .drive(client.run_group::<LookupById, _, _, _>([1, 2], &mut read))?
                .ok()
                .expect("group rows");
            let tx = rt.drive(client.begin())??;
            let mut write = MaybeUninit::uninit();
            let group = [(101, "group-first"), (1, "duplicate"), (102, "skipped")]
                .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true));
            let outcome =
                rt.drive(Client::from(&tx).run_group::<WriteAddOne, _, _, _>(group, &mut write))?;
            let error = rt.drive(tx.finish(outcome))?.err().expect("group failure");
            let failure = match error {
                FinishError::Operation(failure) => failure,
                FinishError::Commit(error)
                | FinishError::Rollback {
                    rollback: error, ..
                } => return Err(error.into()),
            };
            assert!(matches!(failure.sync(), Some(Ok(()))));
            assert!(matches!(
                [0, 1, 2].map(|i| failure.outcome(i).expect("command")),
                [Outcome::Completed(row), Outcome::Server, Outcome::Skipped]
                    if row.decode().map_err(runtime::Operation::Decode)?.name == "group-first"
            ));
            assert_eq!(
                failure
                    .diagnostic(1)
                    .expect("duplicate diagnostic")
                    .code()
                    .as_str(),
                "23505"
            );
            assert_eq!(
                rows[0].decode().map_err(runtime::Operation::Decode)?.name,
                "alice"
            );
            assert_eq!(
                rows[1].decode().map_err(runtime::Operation::Decode)?.name,
                "bob"
            );
            assert!(rt.drive(Lookup::maybe_by_id(client, 101))??.is_none());
            Ok(())
        },
    )
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn commit_reports_rollback() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let tx = client.begin().await?;
            let pid = tx.cancel_token().expect("backend key").pid();
            Write::add(&tx, 101, "rolled-back".into(), 30, 1.0, true)
                .await?;
            let error = Write::add(&tx, 1, "duplicate".into(), 30, 1.0, true).await;
            ::core::assert_eq!(
                error.as_ref().err().and_then(|error| error.as_server())
                    .map(|error| error.fields().code().as_str()),
                Some("23505")
            );
            ::core::assert!(matches!(
                tx.commit().await,
                Err(reply::Error::Driver(cartel_pg::Error::CommitRolledBack))
            ));
            ::core::assert!(
                Lookup::maybe_by_id(client, 101).await.try_own()?.is_none()
            );
            let next = client.begin().await?;
            ::core::assert_eq!(next.cancel_token().expect("backend key").pid(), pid);
            next.rollback().await?;
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn explicit_end() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let tx = client.begin().await?;
            Write::rename(&tx, 1, "explicit-saved".into())
                .await?;
            let saved = Lookup::by_id(&tx, 1)
                .await
                .try_own()?;
            let name = tx.finish(Ok::<_, Infallible>(saved.name.as_str()),
            )
            .await
            .ok()
            .expect("successful transaction finish preserves its value");
            ::core::assert_eq!(name, "explicit-saved");
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "explicit-saved"
            );

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "explicit-rolled-back".into())
                .await?;
            let operation = String::from("operation failed");
            ::core::assert!(matches!(
                tx.finish::<(), _>(Err(operation.as_str())).await,
                Err(FinishError::Operation(error)) if error == operation
            ));
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "explicit-saved"
            );
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn ends() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            {
                let tx = client.begin().await?;
                Write::rename(&tx, 1, "tx-renamed".into())
                    .await?;
                ::core::assert_eq!(
                    Lookup::by_id(&tx, 1)
                        .await
                        .try_own()?
                        .name,
                    "tx-renamed"
                );
                tx.rollback().await?;
            }
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "alice"
            );

            {
                let tx = client.begin().await?;
                Write::rename(&tx, 1, "tx-saved".into())
                    .await?;
                tx.commit().await?;
            }
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "tx-saved"
            );
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn routes_pin() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let tx = client.begin().await?;
            Write::rename(&tx, 1, "tx-only".into())
                .await?;
            let outside = Write::rename(client, 1, "outside".into()).await;
            ::core::assert!(outside.as_ref().is_err_and(|error| ::core::matches!(
                error,
                reply::Error::Driver(cartel_pg::Error::Backpressure { .. })
            )));
            tx.rollback()
                .await?;
            Write::rename(client, 1, "outside".into())
                .await?;
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "outside"
            );
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_tx() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            ::core::assert!(
                fibers::TEST
                    .poll_once(client.begin())
                    .await
                    .is_none()
            );
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "alice"
            );

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "cancelled-finalizer".into())
                .await?;
            drop(tx.finish::<(), Infallible>(Ok(())));
            ::core::assert_eq!(
                Lookup::by_id(client, 1)
                    .await
                    .try_own()?
                    .name,
                "alice"
            );
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_open() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
                let mut tx = client.begin().await?;
                ::core::assert!(
                    fibers::TEST
                        .poll_once(tx.savepoint(Identifier::try_from(&mut String::from("cancel_open")).expect("identifier storage")))
                        .await
                        .is_none()
                );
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
