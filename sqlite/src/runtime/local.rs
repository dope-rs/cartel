use crate::{
    api::{stmt, work::Work},
    catalogs, config, conn, database, open, retry, runtime, sys,
};
use dope_core::{driver::storage, executor::boot};
use std::{cell, marker, pin};

/// Pinned SQLite resources owned by one generative driver domain.
pub struct State<'d, I: catalogs::Catalog> {
    pub(crate) config: config::Config,
    pub(crate) work: Work,
    pub(crate) retry: retry::Retry<'d>,
    pub(crate) statements: stmt::raw::Storage<I>,
    pub(crate) connection: cell::Cell<Option<sys::Connection>>,
    pub(crate) buffers: Buffers,
    pub(crate) borrow: cell::Cell<conn::Borrow>,
    proof: marker::PhantomData<(cell::Cell<&'d I>, marker::PhantomPinned)>,
    pub(crate) database: cell::Cell<Option<database::Input<'d>>>,
}

pub(crate) struct Buffers {
    pub(crate) rows: cell::UnsafeCell<runtime::raw::Span>,
    pub(crate) lookaside: (runtime::raw::Span, crate::Lookaside),
    /// Backs both spans, the statement slots and the connection's lookaside until this state drops.
    pub(in crate::runtime) _memory: runtime::Memory,
}

impl<'d, I: catalogs::Catalog> State<'d, I> {
    pub(in crate::runtime) fn new(
        context: storage::Context<'_, 'd>,
        layout: runtime::Layout<'d, I>,
    ) -> Result<Self, runtime::Error> {
        let (retry, slots, buffers) = runtime::raw::allocate(&layout, context)?;
        let (config, database) = layout.into_parts();
        Ok(Self {
            config,
            work: Work::new(),
            retry,
            statements: slots,
            connection: cell::Cell::new(None),
            buffers,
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

    pub fn config(self: pin::Pin<&Self>) -> &config::Config {
        &self.get_ref().config
    }
}

impl<I: catalogs::Catalog> Drop for State<'_, I> {
    fn drop(&mut self) {
        self.retry.finish();
        if let Some(db) = self.connection.take() {
            self.statements.exclusive().retire_all::<true>(&self.work);
            drop(db);
        }
    }
}
