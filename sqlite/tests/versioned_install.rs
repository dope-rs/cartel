use cartel_sqlite::{Action, Error, Parameters, Progress, open, runtime};
use common::{
    catalog::{BrokenVault, Interrupted, Item, LIMITS, MEMORY, Stable, Vault, VaultTwo},
    plan,
};
use dope_core::executor::Build as _;
use dope_fiber::{dope, fiber};
use dope_test::{fibers, harness::support::file::Directory};
use std::num::NonZero;

pub mod common;

#[test]
fn versioned_install() -> Result<(), plan::Error> {
    let dir =
        Directory::try_new("cartel-versioned", |result| result.expect("directory")).expect("path");
    let rejected = dir.path().join("unsupported.db");
    // SAFETY: this test alone uses SQLite, and the fixture closes SQLite before installation.
    unsafe { plan::Plan::initialize(&rejected, &[], &["PRAGMA user_version=-7"]) }
        .expect("fixture");
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let limits = cartel_sqlite::Limits {
        parameters: Parameters {
            items: 2,
            ..LIMITS.parameters
        },
        ..LIMITS
    };
    let path = dir.path().join("fresh.db");
    plan::Plan::<Vault>::try_file(runtime, &path, &[], limits, MEMORY)?
        .try_run(|app, mut conn| {
            let (mut db, _) = conn.split();
            fibers::TEST.try_run(
                app,
                fiber!('_ => async move {
                    let mut tx = db.transaction().await?;
                    Item::add(&mut tx, 7, 42).await?;
                    tx.commit().await
                }),
            )
        })
        .expect("install")?;
    let id = plan::Plan::<Vault>::try_file(runtime, &path, &[], limits, MEMORY)?
        .try_run(|app, mut conn| {
            let (mut db, _) = conn.split();
            fibers::TEST.try_run(app, Item::id_for(&mut db, 42))
        })
        .expect("reopen")?;
    assert_eq!(id, 7);
    for (file, expected) in [(&path, None), (&rejected, Some(-7))] {
        let target = cartel_sqlite::OpenOptions::new()
            .access(cartel_sqlite::Access::Read)
            .open(runtime, file)
            .map_err(plan::Error::Client)?;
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
        Err(plan::Failure::Install(open::Error::UnsupportedVersion {
            actual: 1
        }))
    ));
    assert!(matches!(
        plan::Plan::<Vault>::try_file(runtime, &rejected, &[], limits, MEMORY)?.try_install(),
        Err(plan::Failure::Install(open::Error::UnsupportedVersion {
            actual: -7
        }))
    ));
    assert_eq!(
        plan::Plan::try_file(runtime, &rejected, &[], limits, MEMORY)?
            .try_count(Stable::COUNT)
            .expect("retained data")?,
        1
    );
    let broken = dir.path().join("broken.db");
    assert!(
        matches!(plan::Plan::<BrokenVault>::try_file(runtime, &broken, &[], limits, MEMORY)?.try_install(),
        Err(plan::Failure::Install(open::Error::Step(Error::Sqlite { action: Action::Prepare, code })))
            if code.get() == libsqlite3_sys::SQLITE_ERROR)
    );
    let mut bounded = limits;
    bounded.work.open.progress = Progress::new(NonZero::<u64>::MIN.saturating_add(4095));
    bounded.work.cleanup = Progress::new(NonZero::<u64>::MIN);
    let mut memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    memory.statement_bytes = 1 << 20;
    let (storage, config) =
        plan::Plan::<Interrupted>::try_file(runtime, &broken, &[], bounded, memory)?.into_parts();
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
            .try_count(VaultTwo::COUNT)
            .expect("table, index and version rolled back")?,
        0
    );
    Ok(())
}
