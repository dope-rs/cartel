use cartel_sqlite::{Action, Error, Parameters, Progress, open, runtime, sql::Table as _};
use common::{
    catalog::{BrokenVault, Item, LIMITS, MEMORY, Stable, Vault, VaultTwo},
    plan,
};
use dope_core::{driver::schedule::LIMIT, executor::Build as _};
use dope_fiber::{dope, fiber};
use dope_test::fibers;
use std::num::NonZero;

pub mod common;

#[test]
fn versioned_install() -> Result<(), plan::Error> {
    assert_eq!((Item::TABLE, Item::PRIMARY_KEY), ("item", "id"));
    let dir = common::Shutdown::try_dir("cartel-versioned")?;
    let rejected = dir.path().join("unsupported.db");
    // SAFETY: this test alone uses SQLite, and the fixture closes SQLite before installation.
    unsafe { plan::Plan::initialize(&rejected, &[], &["PRAGMA user_version=-7"]) }
        .expect("fixture");
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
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
            fibers::TEST.try_run(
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
            fibers::TEST.try_run(app, Item::id_for(&db, 42))
        })?;
    assert_eq!(id, 7);
    for (file, expected) in [(&path, None), (&rejected, Some(-7))] {
        let target = cartel_sqlite::OpenOptions::new()
            .access(cartel_sqlite::Access::Read)
            .open(runtime, file)?;
        let (storage, config) = plan::Plan::<Vault>::try_new(target, limits, MEMORY)?.into_parts();
        let mut report = open::Completion::new();
        let result = ().run(
            config,
            storage,
            &mut report,
            &mut common::Shutdown,
            |report, storage, core| {
                core.drive(storage.pinned().open(report))
                    .expect("read-only driver")
                    .map(drop)
            },
            |result| result.expect("driver scope"),
        );
        match expected {
            None => result.expect("provisioned version"),
            Some(value) => assert!(
                matches!(result, Err(open::Error::UnsupportedVersion {actual}) if actual == value)
            ),
        }
        report.take().expect("cleanup");
    }

    assert!(matches!(
        plan::Plan::<VaultTwo>::try_file(runtime, &path, &[], limits, MEMORY)?.try_install(),
        Err(open::RunError::Install(open::Error::UnsupportedVersion {
            actual: 1
        }))
    ));
    assert!(matches!(
        plan::Plan::<Vault>::try_file(runtime, &rejected, &[], limits, MEMORY)?.try_install(),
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
    assert!(
        matches!(plan::Plan::<BrokenVault>::try_file(runtime, &broken, &[], limits, MEMORY)?.try_install(),
        Err(open::RunError::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code })))
            if code.get() == libsqlite3_sys::SQLITE_ERROR)
    );
    let mut bounded = limits;
    bounded.work.open.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(4095));
    bounded.work.cleanup = Progress::new(NonZero::<u64>::MIN);
    let mut memory = MEMORY;
    memory.statement_bytes = 1 << 20;
    let (storage, config) = plan::Plan::<BrokenVault<{ LIMIT * 3 / 4 }>>::try_file(
        runtime,
        &broken,
        &[],
        bounded,
        memory,
    )?
    .into_parts();
    let mut report = open::Completion::new();
    ().run(
        config,
        storage,
        &mut report,
        &mut common::Shutdown,
        |report, storage, core| {
            let install = storage.pinned().install(report);
            assert!(core.drive(plan::Cancel(install)).expect("cancel"));
        },
        |result| result.expect("driver scope"),
    );
    assert!(matches!(report.take(), Err(open::Failure::Interrupted {
        cause: Error::Sqlite { action: Action::Prepare, code },
        cleanup: Some((Error::WorkExhausted, None)),
    }) if code.get() == libsqlite3_sys::SQLITE_ERROR));
    report.take().expect("errors observed once");
    assert_eq!(
        plan::Plan::try_file(runtime, &broken, &[], limits, MEMORY)?
            .try_count("table, index and version rolled back", VaultTwo::COUNT)?,
        0
    );
    Ok(())
}
