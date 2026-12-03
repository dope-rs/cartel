use cartel_sqlite::{open, runtime};
use common::{AssertReclaimed, engine::heap::*, forget, plan};
use dope_core::executor::Build as _;

pub mod common;

#[test]
fn forgotten_app_retires() -> Result<(), plan::Error> {
    let memory = MEMORY.ok_or(plan::Error::Lookaside)?;
    // SAFETY: this sole test installs SQLite before native calls on its worker.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    for expected in [forget::Stage::Pending, forget::Stage::Installed] {
        let commands = match expected {
            forget::Stage::Pending => forget::COMMANDS,
            forget::Stage::Installed => COMMANDS,
        };
        let (layout, config) =
            plan::Plan::<Db>::try_memory(runtime, commands, LIMITS, memory)?.into_parts();
        ().run(
            config,
            layout,
            expected,
            &mut AssertReclaimed,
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
            |native| native.expect("native runtime"),
        );
    }
    let count = plan::Plan::<Db>::try_memory(runtime, COMMANDS, LIMITS, memory)?
        .try_count(Db::CHECK, |native| native.expect("native runtime"))
        .expect("subsequent SQLite installation")?;
    assert_eq!(count, 1);
    Ok(())
}
