use crate::{
    api::stmt::{self, control},
    catalogs, config, database,
    runtime::{self, heap, local},
};
use dope_core::driver::settings::{claim, errors};
use dope_core::driver::{
    settings::{self, demands::slots::Slots},
    storage,
};
use heap::layout;
use std::marker;

/// Exact SQLite storage factory for one driver domain and query catalog.
pub struct Layout<'sql, I: catalogs::Catalog> {
    settings: local::Settings,
    sqlite: layout::Layout,
    database: database::Input<'sql>,
    backing_bytes: usize,
    lookaside: crate::memory::Lookaside,
    marker: marker::PhantomData<I>,
}

impl<'sql, I: catalogs::Catalog> Layout<'sql, I> {
    pub(super) const fn dimensions(&self) -> (layout::Layout, usize, usize, usize) {
        (
            self.sqlite,
            self.settings.config.result_bytes(),
            self.backing_bytes,
            self.lookaside.bytes(),
        )
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        local::Settings,
        database::Input<'sql>,
        crate::memory::Lookaside,
    ) {
        (self.settings, self.database, self.lookaside)
    }

    pub(crate) fn try_new(
        database: database::Input<'sql>,
        open_sql: usize,
        limits: crate::Limits,
        memory: crate::Memory,
    ) -> Result<Self, database::Error> {
        use runtime::Error::{
            CapacityOverflow, SqliteBytes, SqliteCapacity, SqliteMemory, StatementSqlBytes,
        };
        use runtime::raw::Span;

        let shape = catalogs::Shape::try_of::<I>().map_err(database::Error::Catalog)?;
        let config = config::Config::from_parts(limits, memory)?;
        let sqlite = layout::Layout::new(memory.sqlite_bytes).ok_or(SqliteBytes)?;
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
        let backing = sqlite
            .backing()
            .ok_or(CapacityOverflow)?
            .checked_add(rows)
            .ok_or(CapacityOverflow)?
            .checked_add(slots)
            .ok_or(CapacityOverflow)?
            .checked_add(aside)
            .ok_or(CapacityOverflow)?;
        let retained = memory
            .cache
            .main_bytes
            .checked_add(memory.cache.temporary_bytes)
            .ok_or(CapacityOverflow)?
            .checked_add(memory.statement_bytes)
            .ok_or(CapacityOverflow)?;
        let values = sqlite.capacity();
        if retained > values {
            return Err(SqliteCapacity.into());
        }
        if values > i32::MAX as usize {
            return Err(SqliteMemory { actual: values }.into());
        }
        let actual = shape
            .max_sql_bytes
            .max(control::MAX_SQL_BYTES)
            .max(open_sql);
        if actual > i32::MAX as usize {
            return Err(StatementSqlBytes { actual }.into());
        }
        let sql = actual as i32;
        Ok(Self {
            settings: local::Settings {
                config,
                value_bytes: values as i32,
                statement_sql_bytes: sql,
            },
            sqlite,
            database,
            backing_bytes: backing,
            lookaside: memory.lookaside,
            marker: marker::PhantomData,
        })
    }
}

impl<I: catalogs::Catalog> settings::Resource for Layout<'_, I> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let timers = match self.settings.config.work.alarm() {
            config::Alarm::Omit => Slots::ZERO,
            config::Alarm::Reserve => Slots::fixed::<1>(),
        };
        needs.include(
            claim::Claim::new(settings::Routes::EMPTY)
                .schedule(settings::Schedule::new(Slots::ZERO, timers)),
        )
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
        mut context: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        local::State::new(&mut context, self)
    }
}
