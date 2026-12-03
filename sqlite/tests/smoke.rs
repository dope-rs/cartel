use crate::common::{AssertReclaimed, database::Db, plan};
use cartel_sqlite::{
    Error, open,
    runtime::{self, Runtime},
};
use dope_core::executor::{Build as _, session::Session};
use dope_test::fibers;

pub mod common;

#[test]
fn smoke_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once before native calls on its worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    repeat_open_is_rejected(runtime)?;
    plan::Plan::try_schema(runtime)?
        .try_app(
            |driver| {
                {
                    let mut first = driver.root_client().map_err(plan::Error::Client)?;
                    let (mut native, mut arena) = first.split();
                    let name = fibers::TEST
                        .try_run(
                            driver,
                            Db::USER_NAME.first::<String, _>(
                                &mut native,
                                arena.reborrow(),
                                (1_i64, ()),
                            ),
                        )
                        .map_err(plan::Error::Run)?
                        .map_err(plan::Error::Call)?;
                    assert_eq!(name, "alice");
                    assert!(matches!(
                        driver.root_client(),
                        Err(Error::LocalConnectionBorrowed)
                    ));
                }
                let mut next = driver.root_client().map_err(plan::Error::Client)?;
                let (mut native, mut arena) = next.split();
                let name = fibers::TEST
                    .try_run(
                        driver,
                        Db::USER_NAME.first::<String, _>(
                            &mut native,
                            arena.reborrow(),
                            (2_i64, ()),
                        ),
                    )
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                assert_eq!(name, "bob");
                Ok(())
            },
            &mut AssertReclaimed,
            |native| native.expect("native runtime"),
        )
        .expect("SQLite connection scope")
}

fn repeat_open_is_rejected(runtime: Runtime) -> Result<(), plan::Error> {
    let (layout, config) = plan::Plan::try_schema(runtime)?.into_parts();
    ().run(
        config,
        layout,
        (),
        &mut AssertReclaimed,
        |(), stage, core| {
            let mut cleanup = open::Completion::new();
            let state = stage.pinned();
            drop(state.install(&mut cleanup));
            let live = core
                .drive(state.install(&mut cleanup))
                .expect("SQLite installation driver")
                .expect("SQLite first installation");
            Session::run(core, live, |_| ()).expect("SQLite installation scope");
            cleanup.take().expect("SQLite installation cleanup");
            assert!(matches!(
                core.drive(state.install(&mut cleanup)),
                Ok(Err(open::Error::AlreadyStarted))
            ));
        },
        |native| native.expect("native runtime"),
    );
    Ok(())
}
