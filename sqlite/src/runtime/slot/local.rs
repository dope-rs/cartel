use crate::api::{stmt, work};
use crate::{catalogs, runtime, sys};
use std::mem;

pub(crate) struct Local<I: catalogs::Catalog> {
    pub(crate) connection: mem::ManuallyDrop<Option<sys::Connection>>,
    pub(crate) statements: stmt::Storage<I>,
    pub(crate) lookaside: runtime::raw::Span,
    pub(crate) lookaside_layout: crate::memory::Lookaside,
}

impl<I: catalogs::Catalog> Local<I> {
    pub(crate) fn new(
        statements: stmt::Storage<I>,
        lookaside: runtime::raw::Span,
        lookaside_layout: crate::memory::Lookaside,
    ) -> Self {
        Self {
            connection: mem::ManuallyDrop::new(None),
            statements,
            lookaside,
            lookaside_layout,
        }
    }

    pub(crate) fn finish(&mut self, work: &work::Work) {
        if let Some(db) = self.connection.take() {
            let _scope = work.heap.enter();
            work.refresh(&db);
            self.statements.retire_all::<true>(work);
            drop(db);
        }
    }
}
