use crate::{
    api::{stmt, work::Work},
    catalogs, config,
    conn::app,
    database, open, retry, runtime, sys,
};
use dope_core::{driver::storage, executor::boot};
use o3::alloc::array;
use std::{cell, marker, pin};

/// Pinned SQLite resources owned by one generative driver domain.
pub struct State<'d, I: catalogs::Catalog + 'd>(pub(crate) Source<'d, I>);

type Source<'d, I> = array::raw::Partition<Fields<'d, I>, app::Retired>;
pub(crate) struct Fields<'d, I: catalogs::Catalog> {
    pub(crate) config: config::Config,
    pub(crate) work: Work,
    pub(crate) retry: retry::Retry<'d>,
    pub(crate) connection: sys::Database,
    pub(crate) lookaside: crate::Lookaside,
    proof: marker::PhantomData<(cell::Cell<(&'d (), I)>, marker::PhantomPinned)>,
    pub(crate) database: cell::Cell<Option<database::Input<'d>>>,
}

impl<I: catalogs::Catalog> array::raw::Plane for Fields<'_, I> {
    type Item = stmt::Prepared;
    const COUNT: usize = I::STATEMENTS.len() + config::CTRL_STMTS;
}

impl<'d, I: catalogs::Catalog> State<'d, I> {
    pub(in crate::runtime) fn new<'sql: 'd>(
        context: storage::Context<'_, 'd>,
        layout: runtime::Layout<'sql, I>,
    ) -> Result<Self, runtime::Error> {
        let storage = layout
            .backing
            .try_allocate()
            .map_err(runtime::Error::Allocation)?;
        let retry = if layout.config.work.is_timed() {
            retry::Retry::timed(
                context
                    .timer()
                    .try_alarm()
                    .map_err(runtime::Error::TimerCapacity)?,
            )
        } else {
            retry::Retry::yielding()
        };
        Ok(Self(storage.bind(Fields {
            config: layout.config,
            work: Work::new(),
            retry,
            connection: sys::Database::default(),
            lookaside: layout.lookaside,
            proof: marker::PhantomData,
            database: cell::Cell::new(Some(layout.database)),
        })))
    }

    /// Delivers retained cleanup errors to `report` after this installation is dropped.
    pub fn install<'local>(
        self: pin::Pin<&'local Self>,
        report: &'local mut open::Completion,
    ) -> impl boot::Root<'d, Output = Result<crate::Installed<'local, 'd, I>, open::Error>> {
        app::Open::<I, true>::Starting(app::Start::Input {
            local: self,
            report,
        })
    }

    /// Prepares this catalog on an externally provisioned database.
    pub fn open<'local>(
        self: pin::Pin<&'local Self>,
        report: &'local mut open::Completion,
    ) -> impl boot::Root<'d, Output = Result<crate::Installed<'local, 'd, I>, open::Error>> {
        app::Open::<I, false>::Starting(app::Start::Input {
            local: self,
            report,
        })
    }

    pub fn config(self: pin::Pin<&Self>) -> &config::Config {
        &self.get_ref().0.config
    }
}

impl<I: catalogs::Catalog> Drop for State<'_, I> {
    fn drop(&mut self) {
        self.0.retry.finish();
        if let Some(db) = sys::Database::take(app::Close::fallback(self)) {
            let work = &self.0.work;
            db.progress(work);
            db.authorizer(work);
            stmt::Slots::new(&self.0).retire_all::<true>(work);
            drop(db);
        }
    }
}
