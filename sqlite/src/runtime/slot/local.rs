use crate::api::{stmt, work};
use crate::runtime::slot::{Session, lease::Lease};
use crate::{catalogs, config, conn, retry, runtime, sys};
use std::{mem, ptr};

pub(crate) struct Local<I: catalogs::Catalog> {
    owned: Owned<I>,
    arena: runtime::raw::Span,
    lookaside: runtime::raw::Span,
    lookaside_layout: crate::memory::Lookaside,
}

pub(super) struct Owned<I: catalogs::Catalog> {
    // State closes forgotten connections before releasing their allocator backing.
    pub(super) connection: mem::ManuallyDrop<Option<sys::Connection>>,
    statements: stmt::Storage<I>,
}

impl<I: catalogs::Catalog> Local<I> {
    pub(crate) fn new(
        collect: runtime::raw::Span,
        stmts: stmt::Storage<I>,
        aside: runtime::raw::Span,
        layout: crate::memory::Lookaside,
    ) -> Self {
        Self {
            owned: Owned {
                connection: mem::ManuallyDrop::new(None),
                statements: stmts,
            },
            arena: collect,
            lookaside: aside,
            lookaside_layout: layout,
        }
    }

    pub(crate) fn lease<'slot, 'd: 'slot>(
        &'slot mut self,
        retry: retry::raw::Loan<'slot, 'd>,
        report: &'slot mut crate::open::Completion,
    ) -> Vacant<'slot, 'd, I> {
        let owned = ptr::NonNull::from(&mut self.owned);
        Vacant {
            connection: &mut self.owned.connection,
            statements: &mut self.owned.statements,
            arena: &mut self.arena,
            lookaside: &mut self.lookaside,
            lookaside_layout: self.lookaside_layout,
            lease: Lease::new(owned, retry, report),
        }
    }

    pub(crate) fn finish(&mut self, work: &work::Work) {
        if let Some(db) = self.owned.connection.take() {
            work.refresh(&db);
            self.owned.statements.retire_all::<true>(work);
            let _scope = work.heap.enter();
            drop(db);
        }
    }
}

pub(crate) struct Vacant<'slot, 'd: 'slot, I: catalogs::Catalog> {
    connection: &'slot mut Option<sys::Connection>,
    statements: &'slot mut stmt::Storage<I>,
    arena: &'slot mut runtime::raw::Span,
    lookaside: &'slot mut runtime::raw::Span,
    lookaside_layout: crate::memory::Lookaside,
    lease: Lease<'slot, 'd, I>,
}

impl<'slot, 'd: 'slot, I: catalogs::Catalog> Vacant<'slot, 'd, I> {
    pub(crate) fn work(&self) -> &'slot work::Work {
        self.lease.work()
    }

    pub(crate) fn open(
        self,
        db: sys::Connection,
        phase: conn::raw::Vacant<'slot, 'd, I>,
    ) -> Result<
        (
            conn::Installed<'slot, 'd, I, true>,
            &'slot mut runtime::raw::Span,
            crate::memory::Lookaside,
        ),
        crate::Error,
    > {
        let work = self.lease.work();
        work.admit(self.lease.config().work.open.progress)?;
        work.progress(&db, config::Budget::PROGRESS_INTERVAL);
        let state = Session {
            db: self.connection.insert(db),
            statements: self.statements,
            arena: self.arena,
            lease: self.lease,
        };
        Ok((phase.insert(state), self.lookaside, self.lookaside_layout))
    }
}

const _: () = {
    let fields = mem::size_of::<Option<sys::Connection>>()
        + mem::size_of::<stmt::Storage<catalogs::Empty>>()
        + 2 * mem::size_of::<runtime::raw::Span>()
        + mem::size_of::<crate::memory::Lookaside>();
    let align = mem::align_of::<Local<catalogs::Empty>>();
    assert!(mem::size_of::<Local<catalogs::Empty>>() == fields.next_multiple_of(align));
};
