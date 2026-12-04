use crate::common::external::Db;
use crate::common::external::runtime::Limits;
use crate::common::external::{
    own,
    own::Convert as _,
    user::{Lookup, LookupById, User, Write, WriteAddOne},
};
use crate::common::port::Reply;
use cartel_pg::api::tx::Builder;
use cartel_pg::{
    Identifier,
    api::{
        results::group::Outcome,
        tx::FinishError,
    },
    port::config,
    reply,
};
use common::env;
use dope_test::fibers;
use std::convert::Infallible;
use std::env::var_os;
use std::mem::MaybeUninit;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn groups_survive_finish() {
    use std::num::NonZero;

    Db::try_run(
        env::NAMES.map(var_os),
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
            let tx = rt
                .drive(Builder::new(client).begin())?
                .ok()
                .expect("transaction");
            let mut write = MaybeUninit::uninit();
            let outcome = rt.drive(
                tx.query()
                    .run_group::<WriteAddOne, _, _, _>(User::conflicting(), &mut write),
            )?;
            let error = rt.drive(tx.finish(outcome))?.err().expect("group failure");
            let failure = match error {
                FinishError::Operation(failure) => Ok(failure),
                FinishError::Commit(error)
                | FinishError::Rollback {
                    rollback: error, ..
                } => Err(error),
            };
            let failure = failure
                .map_err(|error| format!("{:?}", common::port::Reply::from(&error)))
                .expect("rolled back group failure");
            assert!(matches!(failure.sync(), Some(Ok(()))));
            assert!(matches!(
                [0, 1, 2].map(|i| failure.outcome(i).expect("command")),
                [Outcome::Completed(row), Outcome::Server, Outcome::Skipped]
                    if row.decode().expect("completed insert").name == "group-first"
            ));
            assert_eq!(
                failure
                    .diagnostic(1)
                    .expect("duplicate diagnostic")
                    .code()
                    .as_str(),
                "23505"
            );
            assert_eq!(rows[0].decode().expect("retained first row").name, "alice");
            assert_eq!(rows[1].decode().expect("retained second row").name, "bob");
            assert!(
                rt.drive(Lookup::maybe_by_id(client, 101))?
                    .ok()
                    .expect("rolled back lookup")
                    .is_none()
            );
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn commit_reports_rollback() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                let tx = Builder::new(client).begin().await.map_err(own::Error::Query)?;
                let pid = tx.cancel_token().expect("backend key").pid();
                Write::add(tx.query(), 101, "rolled-back".into(), 30, 1.0, true)
                    .await
                    .try_own()?;
                let error = Write::add(tx.query(), 1, "duplicate".into(), 30, 1.0, true).await;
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
                let next = Builder::new(client).begin().await.map_err(own::Error::Query)?;
                ::core::assert_eq!(next.cancel_token().expect("backend key").pid(), pid);
                next.rollback().await.try_own()?;
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(
                result.is_ok(),
                "rolled-back commit must preserve connection reuse"
            );
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn explicit_end() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                let tx = Builder::new(client)
                    .begin()
                    .await
                    .map_err(own::Error::Query)?;
                Write::rename(tx.query(), 1, "explicit-saved".into())
                    .await
                    .try_own()?;
                let saved = Lookup::by_id(tx.query(), 1)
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

                let tx = Builder::new(client)
                    .begin()
                    .await
                    .map_err(own::Error::Query)?;
                Write::rename(tx.query(), 1, "explicit-rolled-back".into())
                    .await
                    .try_own()?;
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
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "explicit tx ends must preserve values");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn ends() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                {
                    let tx = Builder::new(client)
                        .begin()
                        .await
                        .map_err(own::Error::Query)?;
                    Write::rename(tx.query(), 1, "tx-renamed".into())
                        .await
                        .try_own()?;
                    ::core::assert_eq!(
                        Lookup::by_id(tx.query(), 1)
                            .await
                            .try_own()?
                            .name,
                        "tx-renamed"
                    );
                    tx.rollback().await.map_err(own::Error::Query)?;
                }
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "alice"
                );

                {
                    let tx = Builder::new(client)
                        .begin()
                        .await
                        .map_err(own::Error::Query)?;
                    Write::rename(tx.query(), 1, "tx-saved".into())
                        .await
                        .try_own()?;
                    tx.commit().await.map_err(own::Error::Query)?;
                }
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "tx-saved"
                );
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "tx ends must preserve values");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn routes_pin() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                let tx = Builder::new(client)
                    .begin()
                    .await
                    .map_err(own::Error::Query)?;
                Write::rename(tx.query(), 1, "tx-only".into())
                    .await
                    .try_own()?;
                let outside = Write::rename(client, 1, "outside".into()).await;
                ::core::assert!(outside.as_ref().is_err_and(|error| ::core::matches!(
                    error,
                    reply::Error::Driver(cartel_pg::Error::Backpressure { .. })
                )));
                tx.rollback()
                    .await
                    .try_own()?;
                Write::rename(client, 1, "outside".into())
                    .await
                    .try_own()?;
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "outside"
                );
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "tx routing must preserve pinning");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_tx() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                ::core::assert!(
                    fibers::TEST
                        .poll_once(Builder::new(client).begin())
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

                let tx = Builder::new(client)
                    .begin()
                    .await
                    .map_err(own::Error::Query)?;
                Write::rename(tx.query(), 1, "cancelled-finalizer".into())
                    .await
                    .try_own()?;
                drop(tx.finish::<(), Infallible>(Ok(())));
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "alice"
                );
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "cancelled transactions must roll back");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_open() {
    Db::try_run(env::NAMES.map(var_os),Default::default(),|rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                let mut tx = Builder::new(client)
                    .begin()
                    .await
                    .map_err(own::Error::Query)?;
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
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(
                result.is_ok(),
                "cancelled save opens must release the route"
            );
            Ok(())
        },|reply| assert!(reply.is_ok(), "PostgreSQL reply: {:?}", reply.as_ref().err().map(Reply::from)),|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL fixture");
}
