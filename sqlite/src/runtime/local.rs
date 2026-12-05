use crate::{
    api::{self, stmt, work::Work},
    catalogs, config, conn, database, open, retry,
    runtime::{self, heap, slot},
};
use dope_core::{driver::storage, executor::boot};
use std::{cell, marker, mem, pin};

/// Pinned SQLite resources owned by one generative driver domain.
pub struct State<'d, I: catalogs::Catalog> {
    pub(crate) settings: Settings,
    pub(crate) retry: cell::UnsafeCell<retry::Slot<'d>>,
    pub(crate) work: Work,
    pub(crate) local: cell::UnsafeCell<slot::Local<I>>,
    pub(crate) rows: cell::UnsafeCell<runtime::raw::Span>,
    pub(crate) borrow: cell::Cell<conn::Borrow>,
    proof: marker::PhantomData<(cell::Cell<&'d I>, marker::PhantomPinned)>,
    pub(crate) database: cell::Cell<Option<database::Target<'d>>>,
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
        // SAFETY: this Layout<I> admitted the exact header and every statement slot.
        let stmts = unsafe { stmt::Storage::new(stmts) };
        Ok(Self {
            settings,
            retry: cell::UnsafeCell::new(retry),
            work,
            local: cell::UnsafeCell::new(slot::Local {
                connection: mem::ManuallyDrop::new(None),
                statements: stmts,
                lookaside: storage,
                lookaside_layout: aside,
            }),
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
    ) -> impl boot::Root<'d, Output = Result<conn::Installed<'local, 'd, I>, open::Error>>
    + use<'local, 'd, I> {
        api::Open::Input {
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
        self.retry.get_mut().finish();
        self.local.get_mut().finish(&self.work);
    }
}
