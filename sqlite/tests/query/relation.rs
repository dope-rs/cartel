use crate::common::{
    Probe as _, Sealed as _,
    catalog::{Reading, Readings},
    plan, schema,
};
use cartel_sqlite::{runtime::Runtime, sql::Table as _};
use dope_fiber::fiber;
use dope_test::turn;

#[test]
fn relational_queries() -> Result<(), plan::Error> {
    if !crate::Child::try_run("query::relation::relational_queries").expect("child") {
        return Ok(());
    }
    assert_eq!(Reading::PRIMARY_KEY, r#"id,"bucket""key""#);
    let runtime = Runtime::setup(&[])?;
    let init = [r#"CREATE TABLE readings (
        id INTEGER NOT NULL, "bucket""key" INTEGER NOT NULL, amount INTEGER NOT NULL,
        PRIMARY KEY (id, "bucket""key"))"#];
    plan::Plan::<Readings>::try_memory(runtime, &init, schema::LIMITS, schema::MEMORY)?
        .try_run("installed queries", |app, mut conn| {
            turn::TEST.try_run(
                app,
                fiber!('_ => async move {
                    let (db, mut rows) = conn.split();
                    for (id, bucket, value) in [(1,1,4), (2,1,2), (3,2,8), (2,1,5)] {
                        Reading::put(&db, id, bucket, value).await?;
                    }
                    assert_eq!(Reading::sums(&db, 2).await?, &[(1, Some(18))]);
                    assert_eq!(Reading::count_from(&db, 0).await?, 3);
                    assert!(matches!(Reading::count_from(&db, 1).await, Err(cartel_sqlite::Error::QueryReturnedNoRows)));
                    assert_eq!(Reading::selected(&db, &mut rows, 5).await?, &[2,3,3]);
                    let chain = Reading::chain(&db, 0.1, 0.1).await?;
                    assert!(matches!(chain.as_slice(), [((a, b, c, None), (u32::MAX, zero))]
                        if (a.id, b.id, c.id) == (1, 2, 3) && zero.to_bits() == (-0.0_f32).to_bits()));
                    assert_eq!(Reading::followers(&db, &mut rows).await?, &[(1,2), (3,1)]);
                    assert_eq!(Reading::copy_from(&db, 8, 10).await?, 1);
                    assert_eq!(Reading::copy_from(&db, 9, 10).await?, 0);
                    assert_eq!(Reading::selected(&db, &mut rows, 8).await?, &[3,3,13]);
                    Reading::put(&db, 1, 2, i64::MIN).await?;
                    assert_eq!(Reading::windows(&db, &mut rows).await?, &[
                        (1, (1, 2), (None, Some(1)), Some(2)),
                        (1, (2, 3), (Some(1), Some(2)), Some(2)),
                        (2, (3, 1), (Some(1), Some(3)), Some(3)),
                        (3, (4, 1), (Some(2), Some(13)), None),
                        (13, (5, 2), (Some(3), None), None),
                    ]);
                    assert_eq!(Reading::ratios(&db, 1, 1, 0, -0.0).await?, ((None,None), (None,None), (-2,0.0)));
                    assert_eq!(Reading::ratios(&db, 1, 1, 3, 0.5).await?, ((Some(1),Some(1)), (Some(2.0),None), (-2,0.25)));
                    assert!(matches!(Reading::ratios(&db, 2, 2, 1, 1.0).await, Err(cartel_sqlite::Error::QueryReturnedNoRows)));
                    assert!(matches!(Reading::ratios(&db, 1, 2, -1, 1.0).await, Err(cartel_sqlite::Error::ColumnType {
                        column: 0, expected: cartel_sqlite::row::Class::Integer, actual: cartel_sqlite::row::Kind::Real,
                    })));
                    Ok(())
                }),
            )
        })
}
