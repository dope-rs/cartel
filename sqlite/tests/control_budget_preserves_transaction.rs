use cartel_sqlite::{
    Action, Error, OpenOptions, Progress,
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
fn control_budget_preserves_transaction() -> Result<(), plan::Error> {
    // SAFETY: this binary exclusively owns SQLite and its installed allocator.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let database = OpenOptions::new()
        .open_memory(runtime)
        .map_err(plan::Error::Client)?
        .commands(STABLE_COMMANDS)
        .map_err(plan::Error::Client)?;
    let mut limits = common::LIMITS;
    limits.work.call.progress = Progress::new(NonZero::<u64>::MIN);
    plan::Plan::<Stable>::try_new(database, limits, common::MEMORY)?
        .try_run(|driver, mut connection| {
            fibers::TEST.try_run(
                driver,
                dope_fiber::fiber!('_ => async move {
                    let (mut native, _) = connection.split();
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
                    assert_eq!(Stable::SELECT_ITEM.value::<i64, _>(&mut native, ()).await?, 1);
                    Ok::<(), Error>(())
                }),
            )
        })
        .expect("transaction control installation")
}
