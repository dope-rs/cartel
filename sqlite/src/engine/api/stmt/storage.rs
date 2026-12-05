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
            let _grant = work.meter.grant();
            stmt::persistent(db, work, sql, 0, 0)?
        } else {
            // SAFETY: this sole opening owner retains the next vacant catalog slot.
            let meta = unsafe { I::STATEMENTS.get_unchecked(index - control::SQL.len()) };
            stmt::persistent(db, work, meta.sql, meta.parameters, meta.columns)?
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
            self.entries().add(index).write(stmt);
            self.count.write(index + 1);
        }
        *used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }

    pub(crate) fn select<C: control::Program<I>>(&mut self) -> &mut stmt::Prepared<'_> {
        // SAFETY: only the completed catalog is published. C is either its admitted
        // Statement value or one of the three private control selections.
        unsafe { &mut *self.entries().add(C::SLOT) }
    }

    pub(in crate::engine::api) fn rollback(&mut self, work: &work::Work) -> Result<(), sys::Fault> {
        let _grant = work.meter.grant();
        let stmt = self.select::<control::Control<2>>();
        stmt.step::<I, control::Control<2>, 0>(exec::Tx::NONE, work)?;
        stmt.reset::<I, control::Control<2>, 0>(exec::Tx::NONE, work)
    }

    fn entries(&self) -> *mut stmt::Prepared<'_> {
        self.count.as_ptr().wrapping_add(1).cast()
    }

    pub(crate) fn len(&self) -> usize {
        // SAFETY: the original partition retains this initialized header.
        unsafe { self.count.read() }
    }

    pub(crate) fn retire_one(&mut self, work: &work::Work) -> stmt::Inventory {
        if let Some(last) = self.len().checked_sub(1) {
            // SAFETY: this exclusive owner finalizes before shortening the live prefix.
            unsafe {
                (&raw const (*self.entries().add(last)).statement)
                    .read()
                    .retire(work);
                self.count.write(last);
            }
            if last != 0 {
                return stmt::Inventory::Populated;
            }
        }
        stmt::Inventory::Empty
    }

    pub(crate) fn inventory(&self) -> stmt::Inventory {
        if self.len() == 0 {
            stmt::Inventory::Empty
        } else {
            stmt::Inventory::Populated
        }
    }

    pub(crate) fn retire_all<const FORWARD: bool>(&mut self, work: &work::Work) {
        let n = self.len();
        if n == 0 {
            return;
        }
        let entries = self.entries();
        for i in 0..n {
            let index = if FORWARD { i } else { n - 1 - i };
            // SAFETY: this exclusive owner retains all n initialized statements until retirement.
            unsafe { (&raw const (*entries.add(index)).statement).read() }.retire(work);
        }
        unsafe { self.count.write(0) };
    }
}

const _: () = assert!(mem::size_of::<Storage<catalogs::Empty>>() == mem::size_of::<usize>());
