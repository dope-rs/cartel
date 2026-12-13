use cartel_sqlite::{open, runtime::Runtime};
use common::{
    Sealed as _,
    forget::{self, Db, LIMITS, MEMORY},
    plan,
};

pub mod common;

#[test]
fn forgotten_app_retires() -> Result<(), plan::Error> {
    let runtime = Runtime::setup(&[])?;
    for (stage, commands) in [
        (forget::Stage::Pending, forget::COMMANDS),
        (forget::Stage::Installed, forget::INSTALLED_COMMANDS),
    ] {
        plan::Plan::<Db>::try_memory(runtime, commands, LIMITS, MEMORY)?
            .stored(|storage, core| {
                let mut cleanup = open::Completion::new();
                let result = core.drive(forget::Forgotten {
                    root: storage.pinned().install(&mut cleanup),
                    stage,
                });
                assert!(matches!(result, Ok(Ok(observed)) if observed == stage));
                assert!(cleanup.take().is_ok());
            })
            .expect("native runtime");
    }
    let count = plan::Plan::<Db>::try_memory(runtime, forget::INSTALLED_COMMANDS, LIMITS, MEMORY)?
        .try_count("subsequent SQLite installation", Db::CHECK)?;
    assert_eq!(count, 1);
    Ok(())
}
