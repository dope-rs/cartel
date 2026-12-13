use crate::common::{
    Probe as _, Sealed as _,
    database::{Db, UserQuery},
    plan,
};
use cartel_sqlite::{First, runtime::Runtime};
use dope_fiber::fiber;
use dope_test::turn;

pub mod common;

#[test]
fn mixed_workload() -> Result<(), plan::Error> {
    let runtime = Runtime::setup(&[])?;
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
