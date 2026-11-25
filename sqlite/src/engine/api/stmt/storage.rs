use crate::api::{stmt, work};
use crate::catalogs;
use std::{marker, mem, ptr};

pub(crate) struct Storage<I: catalogs::Catalog> {
    initialized: ptr::NonNull<usize>,
    marker: marker::PhantomData<I>,
}

impl<I: catalogs::Catalog> Storage<I> {
    /// # Safety
    /// The fresh partition has the size and alignment admitted for this catalog
    /// and remains allocated until every statement and this owner have retired.
    pub(crate) unsafe fn new(initialized: ptr::NonNull<usize>) -> Self {
        unsafe { initialized.write(0) };
        Self {
            initialized,
            marker: marker::PhantomData,
        }
    }

    pub(crate) fn retire_all(&mut self, work: &work::Work) {
        // SAFETY: the pinned owner's final exclusive borrow has ended every
        // loan. Forgotten handles are delivered in their original catalog order.
        unsafe { drain::<true>(self.initialized, work) }
    }
}

pub(crate) struct Retirement<'connection> {
    initialized: ptr::NonNull<usize>,
    work: &'connection work::Work,
    borrow: marker::PhantomData<&'connection mut [stmt::Prepared<'connection>]>,
}

impl<'connection> Retirement<'connection> {
    pub(super) fn new<I: catalogs::Catalog>(
        storage: &'connection mut Storage<I>,
        work: &'connection work::Work,
    ) -> Self {
        Self {
            initialized: storage.initialized,
            work,
            borrow: marker::PhantomData,
        }
    }

    pub(super) fn entries(&self) -> *mut stmt::Prepared<'connection> {
        self.initialized.as_ptr().wrapping_add(1).cast()
    }

    pub(super) fn len(&self) -> usize {
        // SAFETY: the original partition retains this initialized header.
        unsafe { self.initialized.read() }
    }

    /// # Safety
    /// The index is the current prefix length and fits the admitted partition.
    pub(super) unsafe fn insert(&mut self, index: usize, statement: stmt::Temporary<'connection>) {
        let statement = mem::ManuallyDrop::new(statement);
        // Transfer the sole prepared owner into this distinct vacant catalog slot.
        unsafe {
            ptr::copy_nonoverlapping(&statement.prepared, self.entries().add(index), 1);
            self.initialized.write(index + 1);
        }
    }

    pub(crate) fn retire_one(&mut self) -> stmt::Inventory {
        if let Some(last) = self.len().checked_sub(1) {
            let _scope = self.work.heap.enter();
            // SAFETY: only this loan removes from the live prefix. Finalization
            // completes before the original header publishes the shorter prefix.
            unsafe {
                stmt::retire((*self.entries().add(last)).statement, self.work);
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

    pub(crate) fn retire_all(&mut self) {
        // SAFETY: this loan owns the remaining initialized prefix exclusively.
        unsafe { drain::<false>(self.initialized, self.work) }
    }
}

impl Drop for Retirement<'_> {
    fn drop(&mut self) {
        self.retire_all();
    }
}

/// # Safety
/// The exclusive caller owns this header, its initialized prefix and the live
/// connection through its synchronous finalizers. No loan can reenter the catalog.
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
