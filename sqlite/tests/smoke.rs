use crate::common::{AssertReclaimed, database::IntegrationDatabase as Db, plan, schema};
use cartel_sqlite::{
    Error, open,
    runtime::{self, Runtime},
};
use dope_core::driver::settings;
use dope_manifold::timing::Throughput;
use dope_test::fibers;

pub mod common;

#[test]
fn smoke_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary installs SQLite once before native calls on its worker.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    repeat_open_is_rejected(runtime)?;
    schema::plan(runtime)?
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
        )
        .expect("SQLite session")
        .expect("SQLite connection scope")
}

fn repeat_open_is_rejected(runtime: Runtime) -> Result<(), plan::Error> {
    let layout = schema::open(runtime)?
        .plan::<Db>(schema::LIMITS, schema::MEMORY)
        .map_err(plan::Error::Plan)?;
    let config = settings::claim::Needs::from_tree(&layout)
        .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
        .map_err(plan::Error::Claim)?;
    dope_test::run_with(
        config,
        layout,
        (),
        &mut AssertReclaimed,
        |(), stage, core| {
            let mut cleanup = open::Completion::new();
            let state = stage.pinned();
            drop(state.install(&mut cleanup));
            let installed = core
                .drive(state.install(&mut cleanup))
                .expect("SQLite installation driver")
                .expect("SQLite first installation");
            core.with_app(installed, |_| ())
                .expect("SQLite installation scope");
            cleanup.take().expect("SQLite installation cleanup");
            assert!(matches!(
                core.drive(state.install(&mut cleanup)),
                Ok(Err(open::Error::AlreadyStarted))
            ));
        },
    );
    Ok(())
}
