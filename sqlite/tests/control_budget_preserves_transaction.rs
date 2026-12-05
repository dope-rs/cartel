use cartel_sqlite::{
    Action, Error, Progress, Value,
    runtime::{self, Runtime},
};
use common::{
    catalog::{STABLE_COMMANDS, Stable},
    plan,
};
use dope_test::fibers;
use std::num::NonZero;

pub mod common;

#[test]
fn control_budget_keeps_tx() -> Result<(), plan::Error> {
    // SAFETY: this binary exclusively owns SQLite and its installed allocator.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let mut limits = common::LIMITS;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN);
    plan::Plan::<Stable>::try_memory(runtime, STABLE_COMMANDS, limits, common::MEMORY)?
        .try_run(
            |driver, mut conn| {
                fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = conn.split();
                    for _ in 0..1_000 {
                        let result = match native.transaction().await {
                            Ok(tx) => tx.rollback().await,
                            Err(error) => Err(error),
                        };
                        if let Err(error) = result {
                            assert!(matches!(error, Error::WorkLimit { action: Action::Step, code }
                                if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT),
                                "transaction budget: {error:?}");
                        }
                    }
                    assert_eq!(Stable::SELECT_ITEM.run::<Value<i64>, _>(&mut native, (), ()).await?, 1);
                    Ok::<(), Error>(())
                }),
            )
            },
            |native| native.expect("native runtime"),
        )
        .expect("transaction control installation")
}
