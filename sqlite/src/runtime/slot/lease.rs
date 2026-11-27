use crate::runtime::slot::local::Owned;
use crate::{api::work, catalogs, config, open, retry};
use std::{marker, ptr};

pub(crate) struct Lease<'slot, 'd, I: catalogs::Catalog> {
    retry: retry::raw::Loan<'slot, 'd>,
    conn: ptr::NonNull<Owned<I>>,
    report: &'slot mut open::Completion,
    ownership: marker::PhantomData<&'slot mut Owned<I>>,
}

impl<'slot, 'd, I: catalogs::Catalog> Lease<'slot, 'd, I> {
    pub(super) fn new(
        conn: ptr::NonNull<Owned<I>>,
        retry: retry::raw::Loan<'slot, 'd>,
        report: &'slot mut open::Completion,
    ) -> Self {
        Self {
            retry,
            conn,
            report,
            ownership: marker::PhantomData,
        }
    }

    pub(crate) fn config(&self) -> &'slot config::Config {
        self.retry.config()
    }

    pub(crate) fn work(&self) -> &'slot work::Work {
        self.retry.work()
    }

    pub(crate) fn open(&mut self) -> retry::raw::Loan<'_, 'd> {
        self.retry.reborrow()
    }

    pub(crate) fn call(&mut self) -> retry::raw::Loan<'_, 'd> {
        self.retry.reborrow()
    }

    pub(crate) fn finish(&mut self) {
        self.retry.finish();
    }
}

impl<I: catalogs::Catalog> Drop for Lease<'_, '_, I> {
    fn drop(&mut self) {
        let work = self.retry.work();
        self.retry.finish();
        // SAFETY: Installed has finalized the original prefix and ended its loans.
        if let Some(db) = unsafe { self.conn.as_mut() }.connection.take() {
            let _scope = work.heap.enter();
            drop(db);
        }
        work.health.complete(&mut self.report.errors);
    }
}
