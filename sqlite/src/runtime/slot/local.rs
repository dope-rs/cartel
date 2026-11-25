use crate::api::{stmt, work};
use crate::retry;
use crate::runtime::slot::{Call, Opening, lease::Lease};
use crate::runtime::{self, heap};
use crate::{catalogs, config, sys};
use o3::mem::lease::Open;
use std::{mem, ptr};

pub(crate) struct Local<I: catalogs::Catalog> {
    owned: Owned<I>,
    arena: runtime::raw::Span,
    work: work::Work,
    lookaside: runtime::raw::Span,
    lookaside_layout: crate::memory::Lookaside,
}

/// The pinned resource owner retains cleanup even when an installation is forgotten.
pub(super) struct Owned<I: catalogs::Catalog> {
    pub(super) connection: Option<crate::sys::Connection>,
    statements: stmt::Storage<I>,
}

impl<I: catalogs::Catalog> Local<I> {
    pub(crate) fn new(
        memory: runtime::raw::Memory,
        sqlite: heap::raw::Span,
        collect: runtime::raw::Span,
        stmts: stmt::Storage<I>,
        aside: runtime::raw::Span,
        layout: crate::memory::Lookaside,
    ) -> Self {
        Self {
            owned: Owned {
                connection: None,
                statements: stmts,
            },
            arena: collect,
            work: work::Work::new(heap::raw::Retained::new(sqlite, memory)),
            lookaside: aside,
            lookaside_layout: layout,
        }
    }

    pub(crate) fn lease<'slot, 'd: 'slot>(
        &'slot mut self,
        retry: retry::raw::Loan<'slot, 'd>,
        report: &'slot mut crate::open::Completion,
    ) -> Vacant<'slot, 'd, I> {
        let arena = &mut self.arena;
        let owned = ptr::NonNull::from(&mut self.owned);
        let lease = Lease::new(owned, retry, &self.work, report);
        Vacant {
            connection: &mut self.owned.connection,
            statements: &mut self.owned.statements,
            arena,
            lookaside: &mut self.lookaside,
            lookaside_layout: self.lookaside_layout,
            lease,
        }
    }
}

impl<I: catalogs::Catalog> Drop for Local<I> {
    fn drop(&mut self) {
        if let Some(db) = self.owned.connection.take() {
            // A forgotten root can leave both callbacks and live statements here.
            self.work.refresh(&db);
            self.owned.statements.retire_all(&self.work);
            let _scope = self.work.heap.enter();
            drop(db);
        }
    }
}

pub(crate) struct Vacant<'slot, 'd, I: catalogs::Catalog> {
    connection: &'slot mut Option<crate::sys::Connection>,
    statements: &'slot mut stmt::Storage<I>,
    arena: &'slot mut runtime::raw::Span,
    lookaside: &'slot mut runtime::raw::Span,
    lookaside_layout: crate::memory::Lookaside,
    lease: Lease<'slot, 'd, I, Open>,
}

impl<'slot, 'd, I: catalogs::Catalog> Vacant<'slot, 'd, I> {
    pub(crate) fn work(&self) -> &'slot work::Work {
        self.lease.work()
    }

    pub(crate) fn open(self, db: sys::Connection) -> Result<Opening<'slot, 'd, I>, crate::Error> {
        let config = self.lease.config();
        let work = self.lease.work();
        let guard = work.begin(config.work.open.progress)?;
        work.progress(&db, config::Budget::PROGRESS_INTERVAL);
        Ok(Opening {
            call: Call {
                guard,
                connection: self.connection.insert(db),
            },
            statements: self.statements,
            arena: self.arena,
            lookaside: self.lookaside,
            lookaside_layout: self.lookaside_layout,
            lease: self.lease,
        })
    }
}

const _: () = {
    let fields = mem::size_of::<Option<crate::sys::Connection>>()
        + mem::size_of::<stmt::Storage<catalogs::Empty>>()
        + 2 * mem::size_of::<runtime::raw::Span>()
        + mem::size_of::<work::Work>()
        + mem::size_of::<crate::memory::Lookaside>();
    let align = mem::align_of::<Local<catalogs::Empty>>();
    assert!(mem::size_of::<Local<catalogs::Empty>>() == fields.next_multiple_of(align));
};
