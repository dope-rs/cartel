use cartel_sqlite::{
    Action, Command, Error, Progress, Value,
    runtime::{self, Runtime},
};
use common::{
    catalog::{STABLE_COMMANDS, Stable},
    plan,
};
use dope_fiber::{dope, fiber};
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
        .try_run(|driver, mut conn| {
            fibers::TEST.try_run(driver, fiber!('_ => async move {
                let (mut native, _) = conn.split();
                let mut attempts = 0;
                let mut committed = 0;
                for id in 1..=3_000_i64 {
                    let result = async {
                        let mut tx = native.transaction().await?;
                        if id % 2 != 0 {
                            return tx.rollback().await;
                        }
                        Stable::INSERT.run::<Command, _>(&mut tx, (), (id, ())).await?;
                        attempts += 1;
                        tx.commit().await?;
                        committed += 1;
                        Ok(())
                    }.await;
                    if let Err(error) = result {
                        assert!(matches!(error, Error::WorkLimit { action: Action::Step, code }
                            if code.primary() == libsqlite3_sys::SQLITE_INTERRUPT),
                            "transaction budget: {error:?}");
                    }
                    if attempts == 1_000 {
                        break;
                    }
                }
                assert_eq!(attempts, 1_000);
                assert!((1..attempts).contains(&committed));
                assert_eq!(Stable::COUNT.run::<Value<i64>, _>(&mut native, (), ()).await?, 1 + committed);
                Ok::<(), Error>(())
            }))
        })
        .expect("transaction control installation")
}
