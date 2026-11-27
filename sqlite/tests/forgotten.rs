use cartel_sqlite::{open, runtime};
use common::{engine::heap::*, forget, plan};
use dope_core::{driver::settings, io};
use dope_manifold::timing::Throughput;
use dope_test::{fibers, scope};

pub mod common;

#[test]
fn forgotten_app_retires() -> Result<(), plan::Error> {
    // SAFETY: this is the only test in the binary and initializes before any SQLite call.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    let report = || {
        |event| assert!(matches!(event, io::Reclaimed::Shutdown))
    };
    for expected in [forget::Stage::Pending, forget::Stage::Installed] {
        let (limits, memory) = (LIMITS, MEMORY);
        let target = match expected {
            forget::Stage::Pending => open(runtime)?
                .commands(forget::COMMANDS)
                .map_err(plan::Error::Client)?,
            forget::Stage::Installed => open(runtime)?,
        };
        let layout = target
            .plan::<HeapDatabase>(limits, memory)
            .map_err(plan::Error::Plan)?;
        let config = settings::claim::Needs::from_tree(&layout)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
            .map_err(plan::Error::Claim)?;
        scope::Driver::new(config).try_run(
            layout,
            scope::Run::new::<runtime::Layout<'_, HeapDatabase>, (), _>(|stage, mut session| {
                let mut cleanup = open::Completion::new();
                let root = stage.pinned().install(&mut cleanup);
                let result = session.drive(forget::Forgotten {
                    root,
                    stage: expected,
                });
                assert!(matches!(
                    result,
                    Ok(Err(forget::Error::Forgotten(stage))) if stage == expected
                ));
                drop(result);
                assert!(cleanup.take().is_ok());
            }),
            report(),
            |result| assert!(result.is_ok()),
        );
    }

    let (limits, memory) = (LIMITS, MEMORY);
    let count = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, limits, memory)?.try_app(
        |driver| {
            let mut conn = driver.root_client().map_err(plan::Error::Client)?;
            fibers::TEST
                .try_run(driver, HeapDatabase::CHECK.fetch_one::<i64, _>(&mut conn, ()))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)
        },
        report(),
        |result| result.expect("SQLite scope"),
    );
    assert_eq!(count.expect("SQLite installation")?, 1);
    Ok(())
}
