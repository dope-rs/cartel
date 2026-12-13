use crate::{
    api::stmt::control,
    catalogs, config, database, open,
    runtime::{self, local},
};
use dope_core::dope_sys::io::reactor::event;
use dope_core::driver::{
    life::{self, domain},
    settings::{self, claim, errors},
    storage,
};
use dope_core::executor::{self, Build, session};
use dope_core::ring::{Engine, Spec};
use o3::alloc::array;
use o3::base::cell::region;

type Reported = <Engine as Spec>::Reported;
type Output<R> = Result<R, open::RunError<R>>;
type Outcome<R> = Result<Output<R>, domain::Error<runtime::Error, Output<R>>>;
type App<'a, 'e, 'l, 'd, I, T> = session::App<'a, 'e, 'd, crate::Installed<'l, 'd, I>, T>;

/// Exact SQLite storage factory for one driver domain and query catalog.
pub struct Layout<'sql, I: catalogs::Catalog> {
    pub(super) config: config::Config,
    pub(super) database: database::Input<'sql>,
    pub(super) backing: array::raw::Layout<local::Fields<'sql, I>>,
    pub(super) lookaside: crate::memory::Lookaside,
}

impl<'sql, I: catalogs::Catalog> Layout<'sql, I> {
    const fn schedule(&self) -> settings::Schedule {
        if self.config.work.is_timed() {
            settings::Schedule::fixed::<0, 1>()
        } else {
            settings::Schedule::ZERO
        }
    }

    pub const fn config(&self, base: settings::Config) -> settings::Config {
        base.set_schedule(base.schedule().resolve(self.schedule()))
    }

    /// Runs the installed database on a dedicated driver and returns its cleanup receipt.
    pub fn run<'p, R, T: event::Report<Event = Reported>>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place,
        report: &mut T,
        run: impl FnOnce(&mut App<'_, '_, '_, '_, I, T>) -> R,
    ) -> Result<(Outcome<R>, Result<(), open::Failure>), executor::Error<'p>> {
        let mut cleanup = open::Completion::new();
        let result = ()
            .try_build(self.config(config), place)?
            .try_run(self, (run, &mut cleanup), Self::enter, report)
            .map_err(|error| error.map_storage(|rejected| rejected.cause));
        Ok((result, cleanup.take()))
    }

    fn enter<'d, R, T: event::Report<Event = Reported>>(
        (run, cleanup): (
            impl FnOnce(&mut App<'_, '_, '_, '_, I, T>) -> R,
            &mut open::Completion,
        ),
        storage: storage::Loan<'_, '_, 'd, Self>,
        core: &mut life::Core<'_, 'd, (), T>,
        _: &'d mut (),
        _: region::Seed<'d, ((), ())>,
    ) -> Output<R> {
        let db = core
            .drive(storage.pinned().install(cleanup))
            .map_err(open::RunError::Boot)?
            .map_err(open::RunError::Install)?;
        session::PROPAGATE
            .run(core, db, (), run)
            .map_err(open::RunError::Session)
    }

    pub(crate) fn try_new(
        database: database::Input<'sql>,
        open_sql: usize,
        limits: crate::Limits,
        memory: crate::Memory,
    ) -> Result<Self, database::Error> {
        use runtime::Error::CapacityOverflow;

        let shape = catalogs::Shape::try_of::<I>().map_err(database::Error::Catalog)?;
        let sql = shape.max_sql_bytes.max(control::MAX_SQL_LEN).max(open_sql);
        let config = config::Config::from_parts(limits, memory, sql)?;
        let backing = array::raw::Layout::new(config.result_bytes(), memory.lookaside.bytes())
            .ok_or(CapacityOverflow)?;
        Ok(Self {
            config,
            database,
            backing,
            lookaside: memory.lookaside,
        })
    }
}

impl<I: catalogs::Catalog> settings::Resource for Layout<'_, I> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::EMPTY).schedule(self.schedule()))
    }
}

impl<I: catalogs::Catalog> storage::Plan for Layout<'_, I> {
    type Output<'p, 'd>
        = local::State<'d, I>
    where
        Self: 'd,
        'd: 'p;
}

impl<I: catalogs::Catalog> storage::Create for Layout<'_, I> {
    type Error = runtime::Error;

    fn try_build<'p, 'd>(
        self,
        context: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        local::State::new(context, self)
    }
}
