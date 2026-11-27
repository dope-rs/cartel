use cartel_sqlite::{Action, Error, open, runtime};
use common::catalog::{LIMITS, MEMORY, Stable, open as file};
use common::plan::{self, SchemaAttempt as Attempt, SchemaError};
use dope_manifold::timing::Throughput;
use dope_core::{driver::settings, executor::session};
use dope_test::{fibers, harness::support::file::Directory, scope};
use std::path::Path;

pub mod common;

#[test]
fn catalog_and_schema_commit_together() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once before opening any connection.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let directory = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "cartel-schema-install",
        |removed| removed.expect("directory cleanup"),
    )
    .expect("directory");
    let path = directory.path().join("store.db");
    for attempt in [
        Attempt::MissingTable,
        Attempt::Refusal,
        Attempt::EarlyCommit,
        Attempt::CommitFailure,
        Attempt::Success,
    ] {
        let plan = file(runtime, &path)?
            .plan::<Stable>(LIMITS, MEMORY)
            .map_err(plan::Error::Plan)?;
        let config = settings::claim::Needs::from_tree(&plan)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
            .map_err(plan::Error::Claim)?;
        scope::Driver::new(config).try_run(
            plan,
            scope::Run::new::<runtime::Layout<'_, Stable>, (), _>(|stage, mut session| {
                let mut report = open::Completion::new();
                match session
                    .drive(stage.pinned().install_immediate(&mut report, |schema| {
                        attempt.initialize(schema)
                    }))
                    .map_err(plan::Failure::Boot)?
                {
                    Ok(live) => {
                        assert!(matches!(attempt, Attempt::Success));
                        session.with_app(&mut session::Completion::new(), live, |mut app| {
                            let mut conn = app.root_client().expect("committed connection");
                            let query = Stable::COUNT.fetch_one::<i64, _>(&mut conn, ());
                            let count = fibers::TEST
                                .try_run(&mut app, query)
                                .expect("drive count")
                                .expect("committed row");
                            assert_eq!(count, 1);
                        })
                        .expect("session");
                    }
                    Err(SchemaError::Rejected(n)) => {
                        assert!(matches!(attempt, Attempt::Refusal));
                        assert_eq!(n, 3);
                    }
                    Err(SchemaError::Open(open::Error::Step(
                        Error::Sqlite { action, code },
                    ))) => {
                        let expected = match attempt {
                            Attempt::MissingTable => {
                                (Action::Prepare, libsqlite3_sys::SQLITE_ERROR)
                            }
                            Attempt::EarlyCommit => (Action::Prepare, libsqlite3_sys::SQLITE_AUTH),
                            Attempt::CommitFailure => {
                                (Action::Step, libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY)
                            }
                            _ => panic!("unexpected SQLite failure: {action:?} {code:?}"),
                        };
                        assert_eq!((action, code.get()), expected);
                    }
                    Err(error) => panic!("installation failed: {error:?}"),
                }
                report.take().expect("native cleanup");
                Ok(())
            }),
            common::assert_reclaimed,
            |outcome| match outcome {
                Ok(output) => output.map_err(plan::Error::Install),
                Err(error) => {
                    let cause = match &error {
                        scope::Error::Create(error) => plan::Cause::<()>::Create(error.kind()),
                        scope::Error::Close(error) => {
                            plan::Cause::Close(error.cause().map_storage(|error| &error.cause))
                        }
                    };
                    Err(cause).expect("driver scope")
                }
            },
        )?;
    }
    let count = plan::Plan::<Stable>::try_new(file(runtime, &path)?, LIMITS, MEMORY)?
        .try_count(Stable::COUNT)
        .expect("reopen")?;
    assert_eq!(count, 1);
    Ok(())
}
