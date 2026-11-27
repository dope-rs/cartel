use crate::common::plan;
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Error, open};
use common::{assert_reclaimed, engine::smoke::*};
use dope_manifold::timing::Throughput;
use dope_core::driver::settings;
use dope_test::{fibers, scope};

pub mod common;

#[test]
fn smoke_contracts() -> Result<(), plan::Error> {
    // SAFETY: this binary has one test; installation precedes every SQLite call.
    // Only Cartel uses installed SQLite; Core handles and allocations remain
    // exclusively owned by their originating worker until release.
    let runtime = Runtime::install(unsafe { runtime::raw::Permit::exclusive() })
        .map_err(plan::Error::Runtime)?;
    repeat_open_is_rejected(runtime)?;
    exclusive_reusable_lease(runtime)?;
    round_trip(runtime)
}

fn repeat_open_is_rejected(runtime: Runtime) -> Result<(), plan::Error> {
    let layout = database(runtime)?
        .plan::<SmokeDatabase>(LIMITS, MEMORY)
        .map_err(plan::Error::Plan)?;
    let config = settings::claim::Needs::from_tree(&layout)
        .and_then(|needs| needs.apply_to(settings::Config::for_profile::<Throughput>()))
        .map_err(plan::Error::Claim)?;
    scope::Driver::new(config).try_run(
        layout,
        scope::Run::new::<runtime::Layout<'_, SmokeDatabase>, (), _>(|stage, mut session| {
            let mut cleanup = open::Completion::new();
            let state = stage.pinned();
            drop(state.install(&mut cleanup));
            assert!(matches!(
                session
                    .drive(state.install(&mut cleanup))
                    .map_err(plan::Failure::Boot)?,
                Err(cartel_sqlite::open::Error::AlreadyStarted)
            ));
            assert!(cleanup.take().is_ok(), "unpolled open cleanup");
            Ok(())
        }),
        assert_reclaimed,
        |outcome| match outcome {
            Ok(output) => output.map_err(plan::Error::Install),
            Err(error) => {
                let cause = match &error {
                    scope::Error::Create(error) => plan::Cause::<()>::Create(error.kind()),
                    scope::Error::Close(error) => {
                        plan::Cause::Close(error.cause().map_storage(|error| &error.cause))
                    }
                };
                Err(cause).expect("SQLite scope")
            }
        },
    )
}

fn exclusive_reusable_lease(runtime: Runtime) -> Result<(), plan::Error> {
    let result = plan::Plan::<SmokeDatabase>::try_new(database(runtime)?, LIMITS, MEMORY)?.try_app(
        |driver| {
            {
                let mut first = driver.client(|ready| ready).map_err(plan::Error::Client)?;
                let user = fibers::TEST
                    .try_run(driver, user_by_id(&mut first, 1))
                    .map_err(plan::Error::Run)?
                    .map_err(plan::Error::Call)?;
                assert_eq!(user.name, "alice");
                let occupied = driver.client(|ready| ready);
                assert!(matches!(occupied, Err(Error::LocalConnectionBorrowed)));
            }

            let mut next = driver.client(|ready| ready).map_err(plan::Error::Client)?;
            let user = fibers::TEST
                .try_run(driver, user_by_id(&mut next, 2))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert_eq!(user.name, "bob");
            Ok(())
        },
        assert_reclaimed,
        |result| result.expect("SQLite scope"),
    );
    result.expect("SQLite application scope failed")
}

fn round_trip(runtime: Runtime) -> Result<(), plan::Error> {
    let result = plan::Plan::<SmokeDatabase>::try_new(database(runtime)?, LIMITS, MEMORY)?.try_run(
        |driver, mut conn| {
            let user = fibers::TEST
                .try_run(driver, user_by_id(&mut conn, 1))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert_eq!(user.id, 1);
            assert_eq!(user.name, "alice");

            let names = fibers::TEST
                .try_run(driver, user_names(&mut conn, 1))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert_eq!(names, &["alice", "bob"]);

            let missing = fibers::TEST
                .try_run(driver, maybe_user(&mut conn, 99))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert!(missing.is_none());

            fibers::TEST
                .try_run(driver, rename(&mut conn, 2, "carol"))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            let user = fibers::TEST
                .try_run(driver, user_by_id(&mut conn, 2))
                .map_err(plan::Error::Run)?
                .map_err(plan::Error::Call)?;
            assert_eq!(user.name, "carol");
            Ok(())
        },
    );
    result.expect("SQLite connection scope failed")
}
