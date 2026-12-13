use crate::common::{
    self, Probe as _, Sealed as _,
    database::{COMMANDS, Db, UserQuery, UserQueryPeerIds, WritableRead},
    engine::capacity::Aligned,
    plan,
};
use cartel_sqlite::runtime::Runtime;
use cartel_sqlite::{
    All, Collect, Command, Error, First, Static, TransactionBehavior, Value, open,
};
use cartel_sqlite::{row, sql::Cursor as _};
use dope_core::executor::session::PROPAGATE;
use dope_fiber::fiber;
use dope_test::turn;
use std::mem;

#[test]
fn query_dispatch() -> Result<(), plan::Error> {
    if !crate::Child::try_run("query::dispatch::query_dispatch").expect("child") {
        return Ok(());
    }
    let entry = UserQueryPeerIds::ENTRY;
    assert_eq!(
        entry.sql,
        concat!(
            r#"SELECT q0."id",q1."id" FROM "users" AS q0 "#,
            r#"INNER JOIN "users" AS q1 ON (q0."id" < q1."id" AND q0."active" = q1."active") "#,
            r#"WHERE (((q1."id" >= ?1 AND (q0."age" >= ?2 OR q1."age" >= ?2)) "#,
            r#"AND q0."nickname" IS NOT NULL) AND q0."name" GLOB ?3)"#,
        )
    );
    assert_eq!((entry.parameters, entry.columns), (3, 2));
    let runtime = Runtime::setup(&[])?;
    assert!(matches!(
        plan::Plan::<WritableRead>::try_memory(
            runtime,
            &COMMANDS[..1],
            common::schema::LIMITS,
            common::schema::MEMORY
        )?
        .try_rejected()?,
        Error::WritableStatement { statement: 0 }
    ));
    plan::Plan::try_schema(runtime)?.stored(|stage, core| {
        let mut cleanup = open::Completion::new();
        let state = stage.pinned();
        drop(state.install(&mut cleanup));
        let live = core.drive(state.install(&mut cleanup)).expect("install driver").expect("install");
        let result = PROPAGATE.run(core, live, (), |driver| {
            {
                let _conn = driver.root_client()?;
                assert!(matches!(driver.root_client(), Err(Error::LocalConnectionBorrowed)));
            }
            let mut conn = driver.root_client()?;
            turn::TEST.try_run(driver, fiber!('_ => async move {
                let mut contacts = UserQuery::contacts(&mut conn);
                let mut bytes = 0;
                while let Some((_, name, avatar)) = contacts.next().await? {
                    bytes += name.len() + avatar.map_or(0, <[u8]>::len);
                }
                contacts.finish().await?;
                assert_eq!(bytes, 15);
                let mut early = Db::MULTIPLE_TEXT_ROWS.cursor::<String, _>(&mut conn, ());
                assert_eq!(early.next().await?, Some("first"));
                early.finish().await?;
                let mut checked = Db::INVALID_TEXT.cursor::<String, _>(&mut conn, ());
                assert_eq!(checked.next().await?, Some("first"));
                assert!(matches!(checked.finish().await, Err(Error::ColumnUtf8 { column: 0, .. })));
                let (mut native, mut arena) = conn.split();
                assert!(matches!(UserQuery::by_id(&native, 2).await?, Some(u) if u.id == 2 && u.name == "bob"));
                for commit in [false, true] {
                    let tx = native.transaction().await?;
                    Db::RENAME_USER.run::<Command, _>(&tx, (), (1_i64, (Static("cancelled"), ()))).await?;
                    if commit { drop(tx.commit()); } else { drop(tx.rollback()); }
                    assert_eq!(Db::USER_NAME.run::<First<String>, _>(&native, arena.reborrow(), (1_i64, ())).await?, "alice");
                }
                let tx = native.transaction().await?;
                Db::RENAME_USER.run::<Command, _>(&tx, (), (1_i64, (Static("TX-renamed"), ()))).await?;
                assert_eq!(Db::USER_NAME.run::<First<String>, _>(&tx, arena.reborrow(), (1_i64, ())).await?, "TX-renamed");
                assert!(matches!(UserQuery::remove(&tx, 2).await?, Some(u) if u.id == 2 && u.name == "bob"));
                assert!(UserQuery::by_id(&tx, 2).await?.is_none());
                assert!(matches!(Db::USER_NAME.run::<First<String>, _>(&tx, arena.reborrow(), (2_i64, ())).await, Err(Error::QueryReturnedNoRows)));
                assert!(matches!(UserQuery::remove_by_status(&tx, false).await?.as_slice(), [u] if u.id == 3));
                tx.rollback().await?;
                assert_eq!(Db::USER_NAME.run::<First<String>, _>(&native, arena.reborrow(), (1_i64, ())).await?, "alice");
                let mut tx = TransactionBehavior::Immediate.begin(&mut conn).await?;
                let mut point = tx.savepoint().await?;
                assert_eq!(UserQuery::increment_age(&point, 1).await?, 31);
                point.rollback_to().await?;
                assert_eq!(UserQuery::increment_age(&point, 1).await?, 31);
                let child = point.savepoint().await?;
                assert_eq!(UserQuery::increment_age(&child, 1).await?, 32);
                mem::forget(child);
                drop(point);
                let kept = tx.savepoint().await?;
                assert_eq!(UserQuery::increment_age(&kept, 1).await?, 31);
                kept.release().await?;
                tx.commit().await?;
                let tx = TransactionBehavior::Exclusive.begin(&mut conn).await?;
                assert_eq!(UserQuery::increment_age(&tx, 1).await?, 32);
                assert!(matches!(UserQuery::remove_by_status(&tx, true).await?.as_slice(),
                    [a, b] if matches!((a.id, b.id), (1, 2) | (2, 1))));
                drop(tx);
                let (native, mut arena) = conn.split();
                let pairs = UserQuery::peer_ids(&native, &mut arena, 30, 2, "[ab]*").await?;
                assert_eq!(pairs, &[(1, 2)]);
                let user = UserQuery::set_fields(&native, 2, "bobby", 26, 7.5).await?;
                assert!(matches!(UserQuery::users(&native).await?.as_slice(), [alice, bob, carol]
                    if alice.age == 31 && *bob == user && carol.avatar.as_deref() == Some(&[0xca, 0xfe][..])));
                let numbers = Db::NUMERIC_CLASSES.run::<Value<(i64, f64, bool)>, _>(&native, (), ()).await?;
                assert_eq!(numbers, (-7, 1.25, true));
                assert_eq!(
                    (
                        user.id,
                        user.name.as_str(),
                        user.age,
                        (user.score, user.active, user.nickname, user.avatar),
                    ),
                    (2, "bobby", 26, (7.5, true, None, None)),
                );

                assert_eq!(UserQuery::increment_age(&native, 2).await?, 27);

                assert!(matches!(
                    Db::MULTIPLE_ROWS.run::<Command, _>(&native, (), ()).await,
                    Err(Error::UnexpectedRows { expected: 0, minimum: 1 })
                ));
                assert!(matches!(
                    Db::MULTIPLE_ROWS.run::<Collect<Aligned>, _>(&native, arena.reborrow(), ()).await,
                    Err(Error::RowLayout { required: 128, available: 64 })
                ));
                assert_eq!(Db::MULTIPLE_ROWS.run::<Value<Aligned>, _>(&native, (), ()).await?.0, 1);
                assert_eq!(Db::MULTIPLE_TEXT_ROWS
                    .run::<First<String>, _>(&native, arena.reborrow(), ()).await?, "first");

                let values = Db::VALUE_CLASSES
                    .run::<First<(Option<String>, String, Vec<u8>, String)>, _>(
                        &native, arena.reborrow(), (),
                    ).await?;
                assert_eq!(values, (None, "", &[][..], "한국어 √"));
                let composites = Db::NULL_COMPOSITES
                    .run::<First<(Option<(i64, String)>, i64, Option<(Option<i64>, String)>, i64)>, _>(
                        &native, arena.reborrow(), (),
                    ).await?;
                assert_eq!(composites, (None, 23, Some((None, "mixed")), 47));
                let error = Db::NULL_COMPOSITES
                    .run::<First<(Option<(i64, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64)>, _>(
                        &native, arena.reborrow(), (),
                    ).await.err().expect("partial NULL row decoded");
                assert!(matches!(error, Error::ColumnType {
                    column: 0, expected: row::Class::Integer, actual: row::Kind::Null,
                }));
                let prefixes = Db::NULL_COMPOSITES
                    .run::<First<(Option<(Option<i64>, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64)>, _>(
                        &native, arena.reborrow(), (),
                    ).await?;
                assert_eq!(prefixes, (Some((None, None, 23)), Some((None, "mixed")), 47));

                let error = Db::MULTIPLE_TEXT_ROWS
                    .run::<First<Vec<u8>>, _>(&native, arena.reborrow(), ())
                    .await.err().expect("text decoded as blob");
                assert!(matches!(error, Error::ColumnType {
                    column: 0, expected: row::Class::Blob, actual: row::Kind::Text,
                }));
                for error in [
                    Db::INVALID_TEXT.run::<First<String>, _>(&native, arena.reborrow(), ()).await.err(),
                    Db::MULTIPLE_TEXT_ROWS.run::<All<String>, _>(&native, (), ()).await.err(),
                ] {
                    assert!(matches!(error, Some(Error::ColumnUtf8 { column: 0, error })
                        if error.valid_up_to() == 0 && error.error_len() == Some(1)));
                }
                Ok::<(), Error>(())
            })).map_err(plan::Error::Run)?.map_err(plan::Error::Call)
        }).expect("SQLite application");
        cleanup.take().expect("SQLite cleanup");
        assert!(matches!(core.drive(state.install(&mut cleanup)), Ok(Err(open::Error::AlreadyStarted))));
        result
    }).expect("SQLite driver")?;

    plan::Plan::<Db>::try_schema(runtime)?.try_run(
        "mixed read and update cycle",
        |app, mut conn| {
            turn::TEST.try_run(
                app,
                fiber!('_ => async move {
                    let (mut native, mut arena) = conn.split();
                    let tx = native.transaction().await?;
                    let ages = [31, 26, 41];
                    for (reads, update) in [
                        ([1_usize, 2, 3, 1], 2_usize),
                        ([3, 1, 2, 3], 1),
                        ([2, 3, 1, 2], 3),
                    ] {
                        for key in reads {
                            let name = Db::USER_NAME
                                .run::<First<String>, _>(&tx, arena.reborrow(), (key as i64, ()))
                                .await?;
                            assert_eq!(name, ["alice", "bob", "carol"][key - 1]);
                        }
                        let expected = ages[update - 1];
                        let id = update as i64;
                        assert_eq!(UserQuery::increment_age(&tx, id).await?, expected);
                        let row = UserQuery::by_id(&tx, id).await?;
                        assert!(matches!(row, Some(row) if row.age == expected));
                    }
                    tx.commit().await?;
                    for (index, expected) in ages.into_iter().enumerate() {
                        let row = UserQuery::by_id(&native, index as i64 + 1).await?;
                        assert!(matches!(row, Some(row) if row.age == expected));
                    }
                    Ok(())
                }),
            )
        },
    )
}
