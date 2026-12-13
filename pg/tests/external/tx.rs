use crate::common::Probe as _;
use crate::common::external::Db;
use crate::common::external::runtime::{self, Limits};
use crate::common::external::user::{Copy, Lookup, LookupById, Write, WriteAddOne};
use cartel_pg::api::Client;
use cartel_pg::api::ExtractFirst;
use cartel_pg::{
    api::results::{
        Row,
        group::{Outcome, Position},
        owned::Convert as _,
    },
    port::config,
    reply,
    schema::TypedQuery as _,
    sql::FinishError,
};
use dope_fiber::session::Drive as _;
use dope_test::turn;
use std::convert::Infallible;
use std::mem::MaybeUninit;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn groups_survive_finish() -> Result<(), runtime::Error> {
    use std::num::NonZero;

    Limits {
        groups: Some(config::Groups {
            active: NonZero::<usize>::MIN,
            records: NonZero::new(2).expect("diagnostic records"),
            bytes: NonZero::new(1024).expect("diagnostic bytes"),
        }),
        ..Limits::default()
    }
    .try_database::<Db>(|rt, client| {
        let mut read = MaybeUninit::uninit();
        let rows = rt
            .drive(
                (),
                client.run_group::<LookupById, _, _, _>([1, 2], &mut read),
            )?
            .ok()
            .expect("group rows");
        let tx = rt.drive((), client.begin())??;
        let mut write = MaybeUninit::uninit();
        let group = [(101, "group-first"), (1, "duplicate"), (102, "skipped")]
            .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true));
        let outcome = rt.drive(
            (),
            Client::from(&tx).run_group::<WriteAddOne, _, _, _>(group, &mut write),
        )?;
        let error = rt
            .drive((), tx.finish(outcome))?
            .err()
            .expect("group failure");
        let failure = match error {
            FinishError::Operation(failure) => failure,
            FinishError::Commit(error)
            | FinishError::Rollback {
                rollback: error, ..
            } => return Err(error.into()),
        };
        assert!(matches!(failure.sync(), Some(Ok(()))));
        let mut outcomes = failure.outcomes();
        assert!(matches!(
            [(); 3].map(|()| outcomes.next().expect("command")),
            [Outcome::Completed(row), Outcome::Server, Outcome::Skipped]
                if row.decode().map_err(runtime::Operation::Decode)?.name == "group-first"
        ));
        let detail = failure.diagnostics().iter().next().expect("duplicate");
        assert_eq!(detail.position, Position::Command(1));
        assert_eq!(detail.fields.code.as_str(), "23505");
        for (row, name) in rows.iter().zip(["alice", "bob"]) {
            assert_eq!(row.decode().map_err(runtime::Operation::Decode)?.name, name);
        }
        assert!(
            rt.drive(
                (),
                LookupById::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(
                    client, 101
                )
            )??
            .is_none()
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn commit_reports_rollback() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            let tx = client.begin().await?;
            let pid = tx.backend_pid().expect("backend pid");
            Write::add(&tx, 101, "rolled-back".into(), 30, 1.0, true)
                .await?;
            let duplicate = Write::add_one(&tx, 1, "duplicate".into(), 30, 1.0, true).await.try_own();
            assert!(matches!(duplicate, Err(reply::Error::Server(error))
                if error.primary().code.as_str() == "23505"));
            ::core::assert!(matches!(
                tx.commit().await,
                Err(reply::Error::Driver(cartel_pg::Error::CommitRolledBack))
            ));
            ::core::assert!(LookupById::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(client, 101).await?.is_none());
            let next = client.begin().await?;
            ::core::assert_eq!(next.backend_pid(), Some(pid));
            next.rollback().await?;
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn ends() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            let tx = client.begin().await?;
            Write::rename(&tx, 1, "tx-renamed".into()).await?;
            Lookup::assert_name(Lookup::by_id(&tx, 1).await, "tx-renamed")?;
            tx.rollback().await?;
            Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "tx-only".into()).await?;
            let outside = Write::rename(client, 1, "outside".into()).await;
            assert!(matches!(&outside, Err(reply::Error::Driver(
                cartel_pg::Error::Backpressure { .. }
            ))));
            tx.rollback().await?;
            Write::rename(client, 1, "outside".into()).await?;
            Lookup::assert_name(Lookup::by_id(client, 1).await, "outside")?;
            drop(outside);

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "tx-saved".into()).await?;
            let ids = [1, 2, 3, 4, 5];
            Copy::bulk(&tx, &ids, &["100", "200", "300", "400", "500"]).await?;
            Copy::relabel(&tx, &[1, 3, 5], &["111", "333", "555"]).await?;
            let checks = ["111", "200", "333", "400", "555"].map(|label| (ids.as_slice(), label));
            for (id, rows) in ids.into_iter().zip(Copy::picked_each(&tx, &checks).await) {
                assert_eq!(rows?, [id]);
            }
            tx.commit().await?;
            Lookup::assert_name(Lookup::by_id(client, 1).await, "tx-saved")?;
            for (id, rows) in ids.into_iter().zip(Copy::picked_each(client, &checks).await) {
                assert_eq!(rows?, [id]);
            }

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "explicit-saved".into()).await?;
            let saved = Lookup::by_id(&tx, 1).await.try_own()?;
            let name = tx.finish(Ok::<_, Infallible>(saved.name.as_str())).await
                .unwrap_or_else(|FinishError::Commit(error)| {
                    panic!("successful transaction finish preserves its value: Commit({:?})", error.kind())
                });
            assert_eq!(name, "explicit-saved");
            Lookup::assert_name(Lookup::by_id(client, 1).await, "explicit-saved")?;

            let tx = client.begin().await?;
            Write::rename(&tx, 1, "explicit-rolled-back".into()).await?;
            let operation = String::from("operation failed");
            assert!(matches!(
                tx.finish::<(), _>(Err(operation.as_str())).await,
                Err(FinishError::Operation(error)) if error == operation
            ));
            Lookup::assert_name(Lookup::by_id(client, 1).await, "explicit-saved")?;
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancels_tx() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        {
            let mut tx = rt.drive((), client.begin())??;
            rt.drive((), Write::rename(&tx, 1, "outer".into()))??;
            let point = rt.drive((), tx.savepoint("drop_me"))??;
            rt.drive((), Write::rename(&point, 1, "inner".into()))??;
        }
        assert_eq!(
            rt.drive((), Lookup::by_id(client, 1))?.try_own()?.name,
            "alice"
        );
        rt.drive(
            (),
            dope_fiber::fiber!('_ => async move {
                assert!(turn::TEST.poll_once(client.begin()).await.is_none());
                Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;

                for (name, pending) in [("cancel_open", true), ("cancel_close", false)] {
                    let mut tx = client.begin().await?;
                    let point = tx.savepoint(name);
                    if pending {
                        assert!(turn::TEST.poll_once(point).await.is_none());
                    } else {
                        drop(point.await?);
                    }
                    Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;
                    drop(tx);
                }

                for (name, finish) in [("cancelled-finalizer", true), ("drop-rollback", false)] {
                    {
                        let tx = client.begin().await?;
                        Write::rename(&tx, 1, name.into()).await?;
                        if finish {
                            drop(tx.finish::<(), Infallible>(Ok(())));
                        }
                    }
                    Lookup::assert_name(Lookup::by_id(client, 1).await, "alice")?;
                }
                Ok(())
            }),
        )?
    })
}
