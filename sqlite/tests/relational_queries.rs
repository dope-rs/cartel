use cartel_sqlite::runtime::{self, Runtime};
use common::{
    catalog::{Reading, Readings},
    plan, schema,
};
use dope_fiber::{dope, fiber};
use dope_test::fibers;

pub mod common;

#[test]
fn relational_queries() -> Result<(), plan::Error> {
    // SAFETY: this test owns native SQLite initialization and shutdown.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let init = [
        r#"CREATE TABLE reading(id INTEGER PRIMARY KEY, "bucket""key" INTEGER NOT NULL, amount INTEGER NOT NULL)"#,
    ];
    plan::Plan::<Readings>::try_memory(runtime, &init, schema::LIMITS, schema::MEMORY)?
        .try_run(|app, mut conn| {
            fibers::TEST.try_run(
                app,
                fiber!('_ => async move {
                    let (mut db, mut rows) = conn.split();
                    for (id, bucket, value) in [(1,1,4), (2,1,2), (3,2,8), (2,1,5)] {
                        Reading::put(&mut db, id, bucket, value).await?;
                    }
                    assert_eq!(Reading::sums(&mut db, &mut rows, 2).await?, &[(1, Some(18))]);
                    assert_eq!(Reading::ranks(&mut db, &mut rows).await?, &[(1,2), (2,1), (3,1)]);
                    assert_eq!(Reading::selected(&mut db, &mut rows, 5).await?, &[2,3,3]);
                    assert_eq!(Reading::next_ids(&mut db, &mut rows).await?, &[(1,Some(2)), (2,Some(3)), (3,None)]);
                    assert_eq!(Reading::neighbors(&mut db, &mut rows).await?, &[(1,None,Some(2)), (2,Some(1),Some(3)), (3,Some(2),None)]);
                    assert_eq!(Reading::followers(&mut db, &mut rows).await?, &[(1,2), (3,1)]);
                    Reading::copy_from(&mut db, 8, 10).await?;
                    assert_eq!(Reading::selected(&mut db, &mut rows, 8).await?, &[3,3,13]);
                    Ok(())
                }),
            )
        })
        .expect("installed queries")
}
