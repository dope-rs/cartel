use crate::runtime;
use o3::base::marker::ThreadBound;
use std::{cell, marker, ptr};

thread_local! {
    static CURRENT: cell::Cell<Option<super::Owner>> = const { cell::Cell::new(None) };
}

pub(crate) struct Retained(ptr::NonNull<super::Arena>, ThreadBound);

#[must_use]
pub(crate) struct Scope<'heap> {
    previous: Option<super::Owner>,
    loan: marker::PhantomData<&'heap Retained>,
}

impl Retained {
    pub(crate) fn new(span: super::Span, memory: runtime::raw::Memory) -> Self {
        let (storage, layout) = span.into_parts();
        let arena = storage.cast::<super::Arena>();
        // SAFETY: the unpublished span is aligned and contains this layout and its backing.
        unsafe { super::Arena::initialize(arena, layout, memory) };
        Self(arena, ThreadBound::NEW)
    }

    pub(crate) fn enter(&self) -> Scope<'_> {
        Scope {
            previous: CURRENT.replace(Some(super::Owner(self.0))),
            loan: marker::PhantomData,
        }
    }

    pub(super) fn allocate(order: super::Order) -> *mut u8 {
        let Some(owner) = CURRENT.get() else {
            return ptr::null_mut();
        };
        owner.allocate(order)
    }
}

impl Drop for Retained {
    fn drop(&mut self) {
        // SAFETY: this counted runtime owner keeps the arena live until release.
        // The worker cannot reenter the allocator during the reference decrement.
        let state = unsafe { &mut *self.0.as_ref().state.get() };
        drop(state.release());
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        CURRENT.set(self.previous);
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Retained>() == word);
    assert!(size_of::<Option<super::Owner>>() == word);
    assert!(size_of::<Scope>() == word);
};
