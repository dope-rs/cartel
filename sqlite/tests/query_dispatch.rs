use crate::common::{
    database::{Db, UserQuery, UserQueryPeerIds},
    engine::capacity::Aligned,
    plan,
};
use cartel_sqlite::row;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Collect, Command, Error, First, Static, Value};
use dope_fiber::{dope, fiber};
use dope_test::fibers;

pub mod common;

#[test]
fn query_dispatch() -> Result<(), plan::Error> {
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
    // SAFETY: this test installs SQLite before native calls and retains every worker owner.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    plan::Plan::try_schema(runtime)?.try_run(|driver, mut conn| {
        fibers::TEST.try_run(driver, fiber!('_ => async move {
            let (mut native, mut arena) = conn.split();
            let pairs = UserQuery::peer_ids(&mut native, &mut arena, 30, 2, "[ab]*").await?;
            assert_eq!(pairs, &[(1, 2)]);
            Db::SET_FIELDS.run::<Command, _>(&mut native, (), (2_i64, (Static("bobby"), (26_i32, (7.5_f64, ()))))).await?;
            let user = UserQuery::by_id(&mut native, &mut arena, 2_i64).await?;
            let numbers = Db::NUMERIC_CLASSES.run::<Value<(i64, f64, bool)>, _>(&mut native, (), ()).await?;
            assert_eq!(numbers, (-7, 1.25, true));
            assert_eq!(
                (
                    user.id,
                    user.name,
                    user.age,
                    (user.score, user.active, user.nickname, user.avatar),
                ),
                (2, "bobby", 26, (7.5, true, None, None)),
            );

            let user = UserQuery::by_id(&mut native, &mut arena, 3_i64).await?;
            assert_eq!(user.avatar, Some(&[0xca, 0xfe][..]));

            assert!(matches!(
                Db::USER_NAME.run::<First<String>, _>(&mut native, arena.reborrow(), (999_i64, ())).await,
                Err(Error::QueryReturnedNoRows)
            ));
            assert!(Db::USER_NAME
                .run::<First<String, false>, _>(&mut native, arena.reborrow(), (999_i64, ()))
                .await?.is_none());
            assert!(matches!(
                Db::MULTIPLE_ROWS.run::<Command, _>(&mut native, (), ()).await,
                Err(Error::UnexpectedRows { expected: 0, minimum: 1 })
            ));
            assert!(matches!(
                Db::MULTIPLE_ROWS.run::<Collect<Aligned>, _>(&mut native, arena.reborrow(), ()).await,
                Err(Error::RowLayout { required: 128, available: 64 })
            ));
            assert_eq!(Db::MULTIPLE_ROWS.run::<Value<i64>, _>(&mut native, (), ()).await?, 1);
            assert_eq!(Db::MULTIPLE_TEXT_ROWS
                .run::<First<String>, _>(&mut native, arena.reborrow(), ()).await?, "first");

            let values = Db::VALUE_CLASSES
                .run::<First<(Option<String>, String, Vec<u8>, String)>, _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(values, (None, "", &[][..], "한국어 √"));
            let composites = Db::NULL_COMPOSITES
                .run::<First<(Option<(i64, String)>, i64, Option<(Option<i64>, String)>, i64)>, _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(composites, (None, 23, Some((None, "mixed")), 47));
            let error = Db::NULL_COMPOSITES
                .run::<First<(Option<(i64, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64)>, _>(
                    &mut native, arena.reborrow(), (),
                ).await.err().expect("partial NULL row decoded");
            assert!(matches!(error, Error::ColumnType {
                column: 0, expected: row::Class::Integer, actual: row::Kind::Null,
            }));
            let prefixes = Db::NULL_COMPOSITES
                .run::<First<(Option<(Option<i64>, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64)>, _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(prefixes, (Some((None, None, 23)), Some((None, "mixed")), 47));

            let error = Db::MULTIPLE_TEXT_ROWS
                .run::<First<Vec<u8>>, _>(&mut native, arena.reborrow(), ())
                .await.err().expect("text decoded as blob");
            assert!(matches!(error, Error::ColumnType {
                column: 0, expected: row::Class::Blob, actual: row::Kind::Text,
            }));
            let error = Db::INVALID_TEXT.run::<First<String>, _>(&mut native, arena.reborrow(), ())
                .await.err().expect("invalid UTF-8 decoded");
            assert!(matches!(error, Error::ColumnUtf8 { column: 0, error }
                if error.valid_up_to() == 0 && error.error_len() == Some(1)));
            Ok::<(), Error>(())
        }))
    },
    ).expect("SQLite row scope")
}
