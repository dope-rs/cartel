use crate::{
    api::{stmt, work::Work},
    catalogs, config, conn, database, retry,
    runtime::{self, slot},
};
use dope_core::driver::storage;
use std::{cell, marker, pin};

/// Pinned SQLite resources owned by one generative driver domain.
pub struct State<'d, I: catalogs::Catalog> {
    pub(crate) config: config::Config,
    pub(crate) retry: cell::UnsafeCell<retry::Slot<'d>>,
    pub(crate) work: Work,
    pub(crate) local: cell::UnsafeCell<slot::Local<I>>,
    pub(crate) rows: cell::UnsafeCell<runtime::raw::Span>,
    pub(crate) borrow: cell::Cell<conn::Borrow>,
    proof: marker::PhantomData<(cell::Cell<&'d I>, marker::PhantomPinned)>,
    pub(crate) value_bytes: i32,
    pub(crate) statement_sql_bytes: i32,
    pub(crate) database: cell::Cell<Option<database::Target<'d>>>,
}

pub(super) struct Settings {
    pub(super) config: config::Config,
    pub(super) value_bytes: i32,
    pub(super) statement_sql_bytes: i32,
}

impl<'d, I: catalogs::Catalog> State<'d, I> {
    pub(in crate::runtime) fn new(
        context: &mut storage::Context<'_, 'd>,
        layout: runtime::Layout<'d, I>,
    ) -> Result<Self, runtime::Error> {
        let (memory, sqlite, rows, stmts, storage) = runtime::raw::Memory::new(&layout)?;
        let (settings, database, aside) = layout.into_parts();
        let Settings {
            config,
            value_bytes,
            statement_sql_bytes,
        } = settings;
        let retry = match config.work.alarm() {
            config::Alarm::Omit => retry::Slot::yielding(),
            config::Alarm::Reserve => retry::Slot::timed(
                context
                    .timer()
                    .try_alarm()
                    .map_err(runtime::Error::TimerCapacity)?,
            ),
        };
        let work = Work::new(runtime::heap::raw::Retained::new(sqlite, memory));
        // SAFETY: this Layout<I> admitted the exact header and every statement slot.
        let statements = unsafe { stmt::Storage::new(stmts) };
        Ok(Self {
            config,
            retry: cell::UnsafeCell::new(retry),
            work,
            local: cell::UnsafeCell::new(slot::Local::new(statements, storage, aside)),
            rows: cell::UnsafeCell::new(rows),
            borrow: cell::Cell::new(conn::Borrow::Vacant),
            proof: marker::PhantomData,
            value_bytes,
            statement_sql_bytes,
            database: cell::Cell::new(Some(database)),
        })
    }

    pub fn config(self: pin::Pin<&Self>) -> &config::Config {
        &self.get_ref().config
    }
}

impl<I: catalogs::Catalog> Drop for State<'_, I> {
    fn drop(&mut self) {
        self.retry.get_mut().finish();
        self.local.get_mut().finish(&self.work);
    }
}
