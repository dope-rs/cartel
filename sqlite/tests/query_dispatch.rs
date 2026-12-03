use crate::common::{
    database::{Db, UserQuery},
    engine::capacity::Aligned,
    plan,
};
use cartel_sqlite::row;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Error, Static};
use dope_test::fibers;

pub mod common;

#[test]
fn query_dispatch() -> Result<(), plan::Error> {
    // SAFETY: this test installs SQLite before native calls and retains every worker owner.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    plan::Plan::try_schema(runtime)?.try_run(|driver, mut conn| {
        fibers::TEST.try_run(driver, dope_fiber::fiber!('_ => async move {
            let (mut native, mut arena) = conn.split();
            Db::SET_FIELDS.execute(&mut native, (2_i64, (Static("bobby"), (26_i32, (7.5_f64, ()))))).await?;
            let user = UserQuery::by_id(&mut native, &mut arena, 2_i64).await?;
            let numbers = Db::NUMERIC_CLASSES.value::<(i64, f64, bool), _>(&mut native, ()).await?;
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
                Db::USER_NAME.first::<String, _>(&mut native, arena.reborrow(), (999_i64, ())).await,
                Err(Error::QueryReturnedNoRows)
            ));
            assert!(Db::USER_NAME
                .optional_first::<String, _>(&mut native, arena.reborrow(), (999_i64, ()))
                .await?.is_none());
            assert!(matches!(
                Db::MULTIPLE_ROWS.execute(&mut native, ()).await,
                Err(Error::UnexpectedRows { expected: 0, minimum: 1 })
            ));
            assert!(matches!(
                Db::MULTIPLE_ROWS.collect::<Aligned, _>(&mut native, arena.reborrow(), ()).await,
                Err(Error::RowLayout { required: 128, available: 64 })
            ));
            assert_eq!(Db::MULTIPLE_ROWS.value::<i64, _>(&mut native, ()).await?, 1);
            assert_eq!(Db::MULTIPLE_TEXT_ROWS
                .first::<String, _>(&mut native, arena.reborrow(), ()).await?, "first");

            let values = Db::VALUE_CLASSES
                .first::<(Option<String>, String, Vec<u8>, String), _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(values, (None, "", &[][..], "한국어 √"));
            let composites = Db::NULL_COMPOSITES
                .first::<(Option<(i64, String)>, i64, Option<(Option<i64>, String)>, i64), _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(composites, (None, 23, Some((None, "mixed")), 47));
            let error = Db::NULL_COMPOSITES
                .first::<(Option<(i64, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64), _>(
                    &mut native, arena.reborrow(), (),
                ).await.err().expect("partial NULL row decoded");
            assert!(matches!(error, Error::ColumnType {
                column: 0, expected: row::Class::Integer, actual: row::Kind::Null,
            }));
            let prefixes = Db::NULL_COMPOSITES
                .first::<(Option<(Option<i64>, Option<i64>, i64)>, Option<(Option<i64>, String)>, i64), _>(
                    &mut native, arena.reborrow(), (),
                ).await?;
            assert_eq!(prefixes, (Some((None, None, 23)), Some((None, "mixed")), 47));

            let error = Db::MULTIPLE_TEXT_ROWS
                .first::<Vec<u8>, _>(&mut native, arena.reborrow(), ())
                .await.err().expect("text decoded as blob");
            assert!(matches!(error, Error::ColumnType {
                column: 0, expected: row::Class::Blob, actual: row::Kind::Text,
            }));
            let error = Db::INVALID_TEXT.first::<String, _>(&mut native, arena.reborrow(), ())
                .await.err().expect("invalid UTF-8 decoded");
            assert!(matches!(error, Error::ColumnUtf8 { column: 0, error }
                if error.valid_up_to() == 0 && error.error_len() == Some(1)));
            Ok::<(), Error>(())
        }))
    },
        |native| native.expect("native runtime"),
    ).expect("SQLite row scope")
}
