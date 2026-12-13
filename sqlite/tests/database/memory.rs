use crate::common::{
    self, Sealed as _,
    catalog::{self, Commands},
    plan,
};
use cartel_sqlite::runtime::{self, Runtime};
use cartel_sqlite::{Action, Error, Lookaside, OpenOptions, database};
use dope_core::{
    driver::{
        life::{creation::Cause::Domain, domain::Cause::Storage, domain::Place},
        schedule::clock::timer::Exhausted,
        settings::{Schedule, demands::slots::Slots},
    },
    executor::Build as _,
};
use std::path;

#[test]
fn validates_lookaside() {
    assert!(Lookaside::try_new(size_of::<usize>() as u16, 1).is_none());
    assert_eq!(Lookaside::try_new(16, 1).map(Lookaside::bytes), Some(16));
    assert!(Lookaside::try_new(65_528, 32_771).is_some());
    assert!(Lookaside::try_new(65_528, 32_772).is_none());
    assert_eq!(Lookaside::DISABLED.bytes(), 0);
}

#[test]
fn native_profile() -> Result<(), plan::Error> {
    if !crate::Child::try_run("database::memory::native_profile").expect("child") {
        return Ok(());
    }
    let Some(runtime) = Runtime::profile()? else {
        return Ok(());
    };
    let (plan, config) =
        plan::Plan::<Commands>::try_memory(runtime, &[], catalog::LIMITS, catalog::MEMORY)?
            .into_parts();
    let mut place = Place::default();
    let config = config.set_schedule(Schedule::new(config.schedule().ready(), Slots::ZERO));
    let driver = ()
        .try_build(config, &mut place)
        .unwrap_or_else(|error| panic!("SQLite driver: {:?}", error.kind()));
    let result = driver
        .try_run(
            plan,
            (),
            |(), _, _, _: &mut (), _| (),
            &mut common::Shutdown,
        )
        .map_err(|error| Domain(error.cause().map_storage(|rejected| rejected.cause)));
    assert!(matches!(
        result,
        Err(Domain(Storage(runtime::Error::TimerCapacity(
            Exhausted::Slots
        ))))
    ));
    let mut memory = catalog::MEMORY;
    memory.results.bytes = usize::MAX & !63;
    assert!(matches!(
        runtime.memory().plan::<Commands>(catalog::LIMITS, memory),
        Err(database::Error::Runtime(runtime::Error::CapacityOverflow))
    ));
    let path = path::Path::new("file::memory:?vfs=unix&cache=shared");
    assert!(!path.exists());
    let target = OpenOptions::new()
        .access(cartel_sqlite::Access::Read)
        .open(runtime, path)?;
    assert!(matches!(
        plan::Plan::<Commands>::try_new(target, catalog::LIMITS, catalog::MEMORY)?.try_rejected()?,
        Error::Sqlite { action: Action::Open, code } if code.primary() == libsqlite3_sys::SQLITE_CANTOPEN
    ));
    Ok(())
}
