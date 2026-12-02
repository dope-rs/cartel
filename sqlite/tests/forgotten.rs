use cartel_sqlite::{open, runtime};
use common::{AssertReclaimed, engine::heap::*, forget, plan};
use dope_core::driver::{
    life::{creation, domain},
    settings,
};
use dope_manifold::timing::Throughput;

pub mod common;

#[test]
fn forgotten_app_retires() -> Result<(), plan::Error> {
    // SAFETY: this sole test installs SQLite before native calls on its worker.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    for expected in [forget::Stage::Pending, forget::Stage::Installed] {
        let target = match expected {
            forget::Stage::Pending => open(runtime)?
                .commands(forget::COMMANDS)
                .map_err(plan::Error::Client)?,
            forget::Stage::Installed => open(runtime)?,
        };
        let layout = target
            .plan::<HeapDatabase>(LIMITS, MEMORY)
            .map_err(plan::Error::Plan)?;
        let config = settings::claim::Needs::from_tree(&layout)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
            .map_err(plan::Error::Claim)?;
        let mut attempt = creation::Attempt::new();
        let driver = attempt.try_driver(config).expect("SQLite driver");
        let mut teardown = domain::Teardown::default();
        let result = domain::Generation::new(driver).try_run(
            &mut teardown,
            layout,
            expected,
            |expected, stage, core| {
                let mut cleanup = open::Completion::new();
                let result = core.drive(forget::Forgotten {
                    root: stage.pinned().install(&mut cleanup),
                    stage: expected,
                });
                assert!(matches!(result,
                    Ok(Err(forget::Error::Forgotten(stage))) if stage == expected));
                drop(result);
                assert!(cleanup.take().is_ok());
            },
            &mut AssertReclaimed,
        );
        assert!(matches!(result, Ok(())), "SQLite forgotten installation");
    }
    let count = plan::Plan::<HeapDatabase>::try_new(open(runtime)?, LIMITS, MEMORY)?
        .try_count(HeapDatabase::CHECK)
        .expect("subsequent SQLite installation")?;
    assert_eq!(count, 1);
    Ok(())
}
