use crate::common::{
    Sealed as _,
    forget::{self, Db, LIMITS, MEMORY},
    plan,
};
use cartel_sqlite::{open, runtime::Runtime};

#[test]
fn retires_app() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::forget::retires_app").expect("child") {
        return Ok(());
    }
    let rt = Runtime::setup(&[])?;
    for (stage, cmds) in [
        (forget::Stage::Pending, forget::COMMANDS),
        (forget::Stage::Installed, forget::INSTALLED_COMMANDS),
    ] {
        plan::Plan::<Db>::try_memory(rt, cmds, LIMITS, MEMORY)?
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
    let count = plan::Plan::<Db>::try_memory(rt, forget::INSTALLED_COMMANDS, LIMITS, MEMORY)?
        .try_count("subsequent SQLite installation", Db::CHECK)?;
    assert_eq!(count, 1);
    Ok(())
}
