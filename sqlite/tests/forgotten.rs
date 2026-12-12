use cartel_sqlite::{open, runtime};
use common::{
    forget::{self, Db, LIMITS, MEMORY},
    plan,
};

pub mod common;

#[test]
fn forgotten_app_retires() -> Result<(), plan::Error> {
    // SAFETY: this sole test installs SQLite before native calls on its worker.
    let runtime = runtime::Runtime::install(unsafe { runtime::raw::Permit::exclusive() })?;
    for expected in [forget::Stage::Pending, forget::Stage::Installed] {
        let commands = match expected {
            forget::Stage::Pending => forget::COMMANDS,
            forget::Stage::Installed => forget::INSTALLED_COMMANDS,
        };
        plan::Plan::<Db>::try_memory(runtime, commands, LIMITS, MEMORY)?
            .stored(|stage, core| {
                let mut cleanup = open::Completion::new();
                let result = core.drive(forget::Forgotten {
                    root: stage.pinned().install(&mut cleanup),
                    stage: expected,
                });
                assert!(matches!(result,
                    Ok(Err(forget::Error::Forgotten(stage))) if stage == expected));
                drop(result);
                assert!(cleanup.take().is_ok());
            })
            .expect("native runtime");
    }
    let count = plan::Plan::<Db>::try_memory(runtime, forget::INSTALLED_COMMANDS, LIMITS, MEMORY)?
        .try_count("subsequent SQLite installation", Db::CHECK)?;
    assert_eq!(count, 1);
    Ok(())
}
