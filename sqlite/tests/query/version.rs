use crate::common::{
    self, Probe as _, Sealed as _,
    catalog::{BrokenVault, Item, LIMITS, MEMORY, STABLE_COMMANDS, Stable, Vault, VaultTwo},
    forget::{Forgotten, Stage},
    plan,
};
use cartel_sqlite::{
    Action, Busy, Error, Parameters, Progress, TransactionBehavior, open, runtime::Runtime,
    sql::Table as _,
};
use dope_core::driver::schedule::LIMIT;
use dope_fiber::fiber;
use dope_test::turn;
use std::{num::NonZero, time::Duration};

type Failing = BrokenVault<{ LIMIT * 3 / 4 }>;

#[test]
fn versioned_install() -> Result<(), plan::Error> {
    if !crate::Child::try_run("query::version::versioned_install").expect("child") {
        return Ok(());
    }
    assert_eq!((Item::TABLE, Item::PRIMARY_KEY), ("item", "id"));
    let dir = common::Shutdown::try_dir("cartel-versioned")?;
    let rejected = dir.path().join("unsupported.db");
    let runtime = Runtime::setup(&[(&rejected, &[], &["PRAGMA user_version=-7"], "fixture")])?;
    let limits = cartel_sqlite::Limits {
        parameters: Parameters {
            items: 2,
            ..LIMITS.parameters
        },
        ..LIMITS
    };
    let path = dir.path().join("fresh.db");
    plan::Plan::<Vault>::try_file(runtime, &path, &[], limits, MEMORY)?.try_run(
        "install",
        |app, mut db| {
            turn::TEST.try_run(
                app,
                fiber!('_ => async move {
                    let tx = db.transaction().await?;
                    Item::add(&tx, 7, 42).await?;
                    tx.commit().await
                }),
            )
        },
    )?;
    let id = plan::Plan::<Vault>::try_file(runtime, &path, &[], limits, MEMORY)?
        .try_run("reopen", |app, db| {
            turn::TEST.try_run(app, Item::id_for(&db, 42))
        })?;
    assert_eq!(id, 7);
    for (file, expected) in [(&path, None), (&rejected, Some(-7))] {
        let target = cartel_sqlite::OpenOptions::new()
            .access(cartel_sqlite::Access::Read)
            .open(runtime, file)?;
        let mut report = open::Completion::new();
        let result = plan::Plan::<Vault>::try_new(target, limits, MEMORY)?
            .stored(|storage, core| {
                core.drive(storage.pinned().open(&mut report))
                    .expect("read-only driver")
                    .map(drop)
            })
            .expect("driver scope");
        match expected {
            None => result.expect("provisioned version"),
            Some(value) => assert!(
                matches!(result, Err(open::Error::UnsupportedVersion {actual}) if actual == value)
            ),
        }
        report.take().expect("cleanup");
    }

    assert!(matches!(
        plan::Plan::<VaultTwo>::try_file(runtime, &path, &[], limits, MEMORY)?.try_install()?,
        Err(open::RunError::Install(open::Error::UnsupportedVersion {
            actual: 1
        }))
    ));
    assert!(matches!(
        plan::Plan::<Vault>::try_file(runtime, &rejected, &[], limits, MEMORY)?.try_install()?,
        Err(open::RunError::Install(open::Error::UnsupportedVersion {
            actual: -7
        }))
    ));
    assert_eq!(
        plan::Plan::try_file(runtime, &rejected, &[], limits, MEMORY)?
            .try_count("retained data", Stable::COUNT)?,
        1
    );
    let broken = dir.path().join("broken.db");
    assert!(matches!(
        plan::Plan::<BrokenVault>::try_file(runtime, &broken, &[], limits, MEMORY)?.try_rejected()?,
        Error::Sqlite { action: Action::Prepare, code } if code.get() == libsqlite3_sys::SQLITE_ERROR
    ));
    let mut bounded = limits;
    bounded.work.open.busy = Busy {
        window: Duration::MAX,
        interval: Duration::ZERO,
        retries: NonZero::<u32>::MIN,
    };
    bounded.work.open.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(4095));
    bounded.work.cleanup = Progress::new(NonZero::<u64>::MIN);
    let mut memory = MEMORY;
    memory.statement_bytes = 1 << 20;
    let peer = plan::Plan::<Stable>::try_file(runtime, &broken, STABLE_COMMANDS, limits, MEMORY)?;
    let plan = plan::Plan::<Failing>::try_file(runtime, &broken, &[], bounded, memory)?;
    let mut report = open::Completion::new();
    plan.stored(|storage, core| {
        peer.try_run("seed items", |driver, mut conn| {
            let tx = turn::TEST
                .try_run(driver, TransactionBehavior::Immediate.begin(&mut conn))?
                .expect("hold writer");
            let install = storage.pinned().install(&mut report);
            let install = core
                .drive(plan::Pending(install))
                .expect("startup")
                .expect("busy yield");
            turn::TEST
                .try_run(driver, tx.rollback())?
                .expect("release writer");
            assert!(
                core.drive(plan::Pending(install))
                    .expect("cleanup")
                    .is_some()
            );
            Ok(Ok(()))
        })
    })??;
    assert!(matches!(report.take(), Err(open::Failure::Interrupted {
        cause: Error::Sqlite { action: Action::Prepare, code },
        cleanup: Some((Error::WorkExhausted, None)),
    }) if code.get() == libsqlite3_sys::SQLITE_ERROR));
    report.take().expect("errors observed once");
    plan::Plan::<Failing>::try_file(runtime, &broken, &[], bounded, memory)?
        .stored(|storage, core| {
            let result = core.drive(Forgotten {
                root: storage.pinned().install(&mut report),
                stage: Stage::Pending,
            });
            assert!(matches!(result, Ok(Ok(Stage::Pending))));
        })
        .expect("driver scope");
    assert!(matches!(report.take(), Err(open::Failure::Interrupted {
        cause: Error::Sqlite { action: Action::Prepare, code },
        cleanup: None,
    }) if code.get() == libsqlite3_sys::SQLITE_ERROR));
    report.take().expect("primary observed once");
    let result = plan::Plan::<Failing>::try_file(runtime, &broken, &[], bounded, memory)?
        .stored(|storage, core| {
            core.drive(storage.pinned().install(&mut report))
                .expect("finish")
                .map(drop)
        })
        .expect("driver scope");
    assert!(matches!(result, Err(open::Error::Step(Error::Sqlite {
        action: Action::Prepare, code,
    })) if code.get() == libsqlite3_sys::SQLITE_ERROR));
    assert!(matches!(
        report.take(),
        Err(open::Failure::Cleanup(Error::WorkExhausted, None))
    ));
    report.take().expect("cleanup observed once");
    assert_eq!(
        plan::Plan::try_file(runtime, &broken, &[], limits, MEMORY)?
            .try_count("table, index and version rolled back", VaultTwo::COUNT)?,
        0
    );
    assert_eq!(
        plan::Plan::try_file(runtime, &broken, &[], limits, MEMORY)?
            .try_count("preserved peer data", Stable::COUNT)?,
        1
    );
    Ok(())
}
