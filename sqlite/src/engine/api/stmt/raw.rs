use crate::api::{
    exec,
    stmt::{self, Prepared, control},
    work,
};
use crate::{catalogs, config, sys};
use std::{marker, mem, ptr};

pub(crate) struct Storage<I: catalogs::Catalog> {
    count: ptr::NonNull<usize>,
    marker: marker::PhantomData<I>,
}

/// The sole live authority over a catalog's count and statement slots.
pub(crate) struct Slots<'s, I: catalogs::Catalog>(&'s Storage<I>);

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

    /// # Safety
    /// No other loan of this catalog may be used while the returned one lives. The caller is the unpublished installation,
    /// the holder of the work scope from its admission through its settlement, or the retirement that follows every client.
    pub(crate) unsafe fn loan(&self) -> Slots<'_, I> {
        Slots(self)
    }

    pub(crate) fn exclusive(&mut self) -> Slots<'_, I> {
        Slots(self)
    }

    /// The header is only ever read and written by value, so a live loan cannot alias this read.
    fn len(&self) -> usize {
        // SAFETY: this partition's header is initialized until its owner releases the allocation.
        unsafe { self.count.read() }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'s, I: catalogs::Catalog> Slots<'s, I> {
    pub(crate) fn prepare(
        &mut self,
        db: &sys::Connection,
        work: &work::Work,
        config: &config::Config,
        used: &mut usize,
    ) -> Result<bool, sys::Failure> {
        let count = self.0.count;
        let index = self.0.len();
        let stmt = if let Some(sql) = control::SQL.get(index) {
            let _grant = work.grant(work::Permission::Control);
            Prepared::new(db, work, *sql, [], [])?
        } else {
            let slot = index - control::SQL.len();
            let Some(meta) = I::STATEMENTS.get(slot) else {
                return Ok(true);
            };
            let stmt = Prepared::new(
                db,
                work,
                stmt::CatalogSql(meta.sql).into(),
                [meta.parameters],
                [meta.columns],
            )?;
            if meta.read_first && !stmt.statement.is_readonly() {
                stmt.statement.retire(work);
                return Err(crate::Error::WritableStatement { statement: slot }.into());
            }
            stmt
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
        // SAFETY: index is below the admitted capacity and this loan owns that vacant slot.
        unsafe {
            entries(&count).add(index).write(stmt);
            count.write(index + 1);
        }
        *used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }

    pub(crate) fn select<C: control::Program<I>>(&mut self) -> &mut stmt::Prepared<'s> {
        Slots(self.0).into_slot::<C>()
    }

    pub(crate) fn into_slot<C: control::Program<I>>(self) -> &'s mut stmt::Prepared<'s> {
        // SAFETY: only the completed catalog is published. C is either its admitted
        // Statement value or one of the three private control selections.
        unsafe { &mut *entries(&self.0.count).add(C::SLOT) }
    }

    pub(in crate::engine) fn control<const SLOT: usize>(
        &mut self,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        let stmt = self.select::<control::Control<SLOT>>();
        stmt.step::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)?;
        stmt.reset::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)
    }

    pub(crate) fn last(&mut self) -> Option<Last<'_>> {
        let index = self.0.len().checked_sub(1)?;
        Some(Last {
            count: self.0.count,
            index,
            loan: marker::PhantomData,
        })
    }

    pub(crate) fn retire_all<const FORWARD: bool>(&mut self, work: &work::Work) {
        let count = self.0.count;
        let n = self.0.len();
        if n == 0 {
            return;
        }
        let entries = entries(&count);
        // SAFETY: this loan retains all n initialized statements and retires each exactly once.
        unsafe {
            for i in 0..n {
                retire(entries.add(if FORWARD { i } else { n - 1 - i }), work);
            }
            count.write(0);
        }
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
