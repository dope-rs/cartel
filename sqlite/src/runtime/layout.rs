use crate::{
    api::stmt::{self, control},
    catalogs, config, database, open,
    runtime::{self, local},
};
use dope_core::dope_sys::{io::reactor::event, table::token::host};
use dope_core::driver::{
    life::creation,
    retained::flight::Arena,
    settings::{self, claim, errors},
    storage,
};
use dope_core::executor::{Build, session};
use std::marker;

/// Exact SQLite storage factory for one driver domain and query catalog.
pub struct Layout<'sql, I: catalogs::Catalog> {
    config: config::Config,
    database: database::Input<'sql>,
    backing_bytes: usize,
    lookaside: crate::memory::Lookaside,
    marker: marker::PhantomData<I>,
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
    pub fn run<R, E, Report: event::Report<Event = <Arena as host::raw::Drain>::Reported>>(
        self,
        config: settings::Config,
        report: &mut Report,
        run: impl for<'app, 'env, 'local, 'd> FnOnce(
            &mut session::App<'app, 'env, 'd, crate::Installed<'local, 'd, I>, Report>,
        ) -> R,
        scope: impl for<'a> FnOnce(creation::Cause<'a, &'a runtime::Error>) -> E,
    ) -> (Result<R, open::RunError<R, E>>, Result<(), open::Failure>) {
        use open::RunError;

        let mut cleanup = open::Completion::new();
        let result = ().run(
            self.config(config),
            self,
            (run, &mut cleanup),
            report,
            |(run, cleanup), storage, core| {
                let db = core
                    .drive(storage.pinned().install(cleanup))
                    .map_err(RunError::Boot)?
                    .map_err(RunError::Install)?;
                session::PROPAGATE
                    .run(core, db, (), run)
                    .map_err(RunError::Session)
            },
            |result| result.unwrap_or_else(|cause| Err(RunError::Scope(scope(cause)))),
        );
        (result, cleanup.take())
    }

    pub(super) const fn dimensions(&self) -> (&config::Config, usize, crate::Lookaside) {
        (&self.config, self.backing_bytes, self.lookaside)
    }

    pub(super) fn into_parts(self) -> (config::Config, database::Input<'sql>) {
        (self.config, self.database)
    }

    pub(crate) fn try_new(
        database: database::Input<'sql>,
        open_sql: usize,
        limits: crate::Limits,
        memory: crate::Memory,
    ) -> Result<Self, database::Error> {
        use runtime::Error::CapacityOverflow;
        use runtime::raw::Span;

        let shape = catalogs::Shape::try_of::<I>().map_err(database::Error::Catalog)?;
        let sql = shape
            .max_sql_bytes
            .max(control::MAX_SQL_BYTES)
            .max(open_sql);
        let config = config::Config::from_parts(limits, memory, sql)?;
        let items = shape
            .statements
            .checked_add(config::CONTROL_STATEMENT_ITEMS)
            .ok_or(CapacityOverflow)?;
        let slots = stmt::bytes(items).ok_or(CapacityOverflow)?;
        let rows = config
            .result_bytes()
            .checked_next_multiple_of(Span::ALIGNMENT)
            .ok_or(CapacityOverflow)?;
        let aside = memory.lookaside.bytes().next_multiple_of(Span::ALIGNMENT);
        let backing = rows
            .checked_add(slots)
            .ok_or(CapacityOverflow)?
            .checked_add(aside)
            .ok_or(CapacityOverflow)?;
        Ok(Self {
            config,
            database,
            backing_bytes: backing,
            lookaside: memory.lookaside,
            marker: marker::PhantomData,
        })
    }
}

impl<I: catalogs::Catalog> settings::Resource for Layout<'_, I> {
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
