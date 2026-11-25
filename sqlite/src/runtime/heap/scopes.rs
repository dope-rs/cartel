use crate::runtime::heap;
use std::{cell, marker, mem, ptr};

thread_local! {
    static CURRENT: cell::Cell<Option<heap::raw::Owner>> = const { cell::Cell::new(None) };
}

#[must_use]
pub(crate) struct Scope<'heap> {
    previous: Option<heap::raw::Owner>,
    loan: marker::PhantomData<&'heap heap::raw::Retained>,
}

impl heap::raw::Retained {
    #[inline]
    pub(crate) fn enter(&self) -> Scope<'_> {
        Scope {
            previous: CURRENT.replace(Some(self.owner())),
            loan: marker::PhantomData,
        }
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        CURRENT.set(self.previous);
    }
}

impl Scope<'_> {
    /// Rejects a new Core allocation when this worker has no admitted arena.
    pub(super) fn allocate(order: heap::raw::Order) -> *mut u8 {
        let Some(owner) = CURRENT.get() else {
            return ptr::null_mut();
        };
        owner.allocate(order)
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Option<heap::raw::Owner>>() == word);
    assert!(mem::size_of::<Scope>() == word);
};
