use crate::api::{stmt, work};
use crate::{catalogs, config};
use std::{marker, mem, ptr};

pub(crate) struct Storage<I: catalogs::Catalog> {
    initialized: ptr::NonNull<usize>,
    marker: marker::PhantomData<I>,
}

impl<I: catalogs::Catalog> Storage<I> {
    /// # Safety
    /// This fresh partition retains the catalog's admitted size and alignment.
    pub(crate) unsafe fn new(initialized: ptr::NonNull<usize>) -> Self {
        unsafe { initialized.write(0) };
        Self {
            initialized,
            marker: marker::PhantomData,
        }
    }

    pub(crate) fn controls(&mut self) -> &mut stmt::Controls<'_> {
        // SAFETY: catalog completion precedes startup COMMIT and published client access.
        unsafe { &mut *self.entries().cast::<stmt::Controls<'_>>() }
    }

    pub(crate) fn lease<Q: catalogs::TypedQuery>(
        &mut self,
        key: catalogs::Statement<I, Q>,
    ) -> &mut stmt::Prepared<'_>
    where
        I: catalogs::HasQuery<Q>,
    {
        let index = config::CONTROL_STATEMENT_ITEMS + key.slot();
        // SAFETY: only the completed catalog is published to clients; this key binds its slot.
        unsafe { &mut *self.entries().add(index) }
    }

    pub(super) fn entries(&self) -> *mut stmt::Prepared<'_> {
        self.initialized.as_ptr().wrapping_add(1).cast()
    }

    pub(crate) fn len(&self) -> usize {
        // SAFETY: the original partition retains this initialized header.
        unsafe { self.initialized.read() }
    }

    /// # Safety
    /// index is the live prefix's next vacant slot in the admitted partition.
    pub(crate) unsafe fn insert(&mut self, index: usize, statement: stmt::Temporary<'_>) {
        let statement = mem::ManuallyDrop::new(statement);
        unsafe {
            ptr::copy_nonoverlapping(&statement.prepared, self.entries().add(index), 1);
            self.initialized.write(index + 1);
        }
    }

    pub(crate) fn retire_one(&mut self, work: &work::Work) -> stmt::Inventory {
        if let Some(last) = self.len().checked_sub(1) {
            let _scope = work.heap.enter();
            // SAFETY: this exclusive owner finalizes before shortening the live prefix.
            unsafe {
                stmt::retire((*self.entries().add(last)).statement, work);
                self.initialized.write(last);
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
        // SAFETY: the original exclusive owner retains this prefix and live database.
        unsafe { drain::<FORWARD>(self.initialized, work) }
    }
}

unsafe fn drain<const FORWARD: bool>(header: ptr::NonNull<usize>, work: &work::Work) {
    let n = unsafe { header.read() };
    if n == 0 {
        return;
    }
    let _scope = work.heap.enter();
    let entries = header.as_ptr().wrapping_add(1).cast::<stmt::Prepared<'_>>();
    for i in 0..n {
        let index = if FORWARD { i } else { n - 1 - i };
        stmt::retire(unsafe { (*entries.add(index)).statement }, work);
    }
    unsafe { header.write(0) };
}

const _: () = assert!(mem::size_of::<Storage<catalogs::Empty>>() == mem::size_of::<usize>());
