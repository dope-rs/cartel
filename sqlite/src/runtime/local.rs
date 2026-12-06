use crate::{
    api::{stmt, work::Work},
    catalogs, config, conn, database, open, retry,
    runtime::{self, heap},
    sys,
};
use dope_core::{driver::storage, executor::boot};
use std::{cell, marker, pin};

/// Pinned SQLite resources owned by one generative driver domain.
pub struct State<'d, I: catalogs::Catalog> {
    pub(crate) settings: Settings,
    pub(crate) work: Work,
    pub(crate) execution: cell::UnsafeCell<Execution<'d, I>>,
    pub(crate) connection: cell::Cell<Option<sys::Connection>>,
    pub(crate) lookaside: (runtime::raw::Span, crate::memory::Lookaside),
    pub(crate) rows: cell::UnsafeCell<runtime::raw::Span>,
    pub(crate) borrow: cell::Cell<conn::Borrow>,
    proof: marker::PhantomData<(cell::Cell<&'d I>, marker::PhantomPinned)>,
    pub(crate) database: cell::Cell<Option<database::Input<'d>>>,
}

pub(crate) struct Execution<'d, I: catalogs::Catalog> {
    pub(crate) retry: retry::Slot<'d>,
    pub(crate) statements: stmt::raw::Storage<I>,
}

pub(crate) struct Settings {
    pub(crate) config: config::Config,
    pub(crate) value_bytes: i32,
    pub(crate) statement_sql_bytes: i32,
}

impl<'d, I: catalogs::Catalog> State<'d, I> {
    pub(in crate::runtime) fn new(
        context: &mut storage::Context<'_, 'd>,
        layout: runtime::Layout<'d, I>,
    ) -> Result<Self, runtime::Error> {
        let (memory, sqlite, rows, stmts, storage) = runtime::raw::Memory::new(&layout)?;
        let (settings, database, aside) = layout.into_parts();
        let retry = match settings.config.work.alarm() {
            config::Alarm::Omit => retry::Slot::yielding(),
            config::Alarm::Reserve => retry::Slot::timed(
                context
                    .timer()
                    .try_alarm()
                    .map_err(runtime::Error::TimerCapacity)?,
            ),
        };
        let work = Work::new(heap::raw::Retained::new(sqlite, memory));
        Ok(Self {
            settings,
            work,
            execution: cell::UnsafeCell::new(Execution {
                retry,
                statements: stmts,
            }),
            connection: cell::Cell::new(None),
            lookaside: (storage, aside),
            rows: cell::UnsafeCell::new(rows),
            borrow: cell::Cell::new(conn::Borrow::Vacant),
            proof: marker::PhantomData,
            database: cell::Cell::new(Some(database)),
        })
    }

    /// Delivers retained cleanup errors to `report` after this installation is dropped.
    pub fn install<'local>(
        self: pin::Pin<&'local Self>,
        report: &'local mut open::Completion,
    ) -> impl boot::Root<'d, Output = Result<crate::Installed<'local, 'd, I>, open::Error>> {
        conn::ffi::Open::<I, true>::Starting(conn::ffi::Start::Input {
            local: self,
            report,
        })
    }

    /// Prepares this catalog on an externally provisioned database.
    pub fn open<'local>(
        self: pin::Pin<&'local Self>,
        report: &'local mut open::Completion,
    ) -> impl boot::Root<'d, Output = Result<crate::Installed<'local, 'd, I>, open::Error>> {
        conn::ffi::Open::<I, false>::Starting(conn::ffi::Start::Input {
            local: self,
            report,
        })
    }

    /// Begins an exclusive installation whose caller chooses the schema operations.
    pub fn begin<'local>(
        self: pin::Pin<&'local Self>,
        report: &'local mut open::Completion,
    ) -> impl boot::Root<'d, Output = Result<crate::Installation<'local, 'd, I>, open::Error>> {
        const { assert!(I::SCHEMA.is_none(), "declared schemas use install") };
        conn::ffi::Start::Input {
            local: self,
            report,
        }
    }

    pub fn config(self: pin::Pin<&Self>) -> &config::Config {
        &self.get_ref().settings.config
    }
}

impl<I: catalogs::Catalog> Drop for State<'_, I> {
    fn drop(&mut self) {
        let local = self.execution.get_mut();
        local.retry.finish();
        if let Some(db) = self.connection.take() {
            conn::ffi::close(db, &self.work, &mut local.statements);
        }
    }
}
