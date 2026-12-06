use crate::api::{
    exec,
    stmt::{self, control},
    work,
};
use crate::{catalogs, config, sys};
use std::{marker, mem, ptr};

pub(crate) struct Storage<I: catalogs::Catalog> {
    count: ptr::NonNull<usize>,
    marker: marker::PhantomData<I>,
}

pub(crate) struct Last<'a> {
    count: ptr::NonNull<usize>,
    index: usize,
    loan: marker::PhantomData<&'a mut usize>,
}

impl<I: catalogs::Catalog> Storage<I> {
    /// # Safety
    /// This fresh partition retains the catalog's admitted size and alignment.
    pub(crate) unsafe fn new(count: ptr::NonNull<usize>) -> Self {
        unsafe { count.write(0) };
        Self {
            count,
            marker: marker::PhantomData,
        }
    }

    pub(crate) fn prepare(
        &mut self,
        db: &sys::Connection,
        work: &work::Work,
        config: &config::Config,
        used: &mut usize,
    ) -> Result<bool, sys::Failure> {
        let index = self.len();
        let stmt = if let Some(sql) = control::SQL.get(index) {
            let _grant = work.grant(work::Permission::Control);
            stmt::persistent(db, work, stmt::CatalogSql(sql), 0, 0)?
        } else {
            // SAFETY: this sole opening owner retains the next vacant catalog slot.
            let meta = unsafe { I::STATEMENTS.get_unchecked(index - control::SQL.len()) };
            stmt::persistent(
                db,
                work,
                stmt::CatalogSql(meta.sql),
                meta.parameters,
                meta.columns,
            )?
        };
        let required = *used + stmt.statement.bytes();
        let limit = config.stmt_bytes();
        if required > limit {
            stmt.statement.retire(work);
            return Err(crate::Error::StatementBytes {
                required,
                available: limit,
            }
            .into());
        }
        // SAFETY: this prefix still owns index and its original admitted capacity.
        unsafe {
            entries(&self.count).add(index).write(stmt);
            self.count.write(index + 1);
        }
        *used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }

    pub(crate) fn select<C: control::Program<I>>(&mut self) -> &mut stmt::Prepared<'_> {
        // SAFETY: only the completed catalog is published. C is either its admitted
        // Statement value or one of the three private control selections.
        unsafe { &mut *entries(&self.count).add(C::SLOT) }
    }

    pub(in crate::engine) fn control<const SLOT: usize>(
        &mut self,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        let stmt = self.select::<control::Control<SLOT>>();
        stmt.step::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)?;
        stmt.reset::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)
    }

    fn len(&self) -> usize {
        // SAFETY: this partition's header is initialized until its owner releases the allocation.
        unsafe { self.count.read() }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn last(&mut self) -> Option<Last<'_>> {
        let index = self.len().checked_sub(1)?;
        Some(Last {
            count: self.count,
            index,
            loan: marker::PhantomData,
        })
    }

    pub(crate) fn retire_all<const FORWARD: bool>(&mut self, work: &work::Work) {
        let n = self.len();
        if n == 0 {
            return;
        }
        let entries = entries(&self.count);
        for i in 0..n {
            let index = if FORWARD { i } else { n - 1 - i };
            // SAFETY: this exclusive owner retains all n initialized statements until retirement.
            unsafe { retire(entries.add(index), work) };
        }
        unsafe { self.count.write(0) };
    }
}

impl Last<'_> {
    pub(crate) fn retire(self, work: &work::Work) -> usize {
        // SAFETY: this exclusive loan retains the last initialized slot and its header.
        unsafe {
            retire(entries(&self.count).add(self.index), work);
            self.count.write(self.index);
        }
        self.index
    }
}

fn entries(count: &ptr::NonNull<usize>) -> *mut stmt::Prepared<'_> {
    count.as_ptr().wrapping_add(1).cast()
}

unsafe fn retire(slot: *mut stmt::Prepared<'_>, work: &work::Work) {
    // SAFETY: the caller transfers the initialized slot's native statement exactly once.
    unsafe { (&raw const (*slot).statement).read() }.retire(work);
}

const _: () = assert!(mem::size_of::<Storage<catalogs::Empty>>() == mem::size_of::<usize>());
