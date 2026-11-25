use crate::runtime::raw::Memory;
use o3::base::marker::ThreadBound;
use std::ptr;

pub(crate) struct Retained(ptr::NonNull<super::Arena>, ThreadBound);

impl Retained {
    pub(crate) fn new(span: super::Span, memory: Memory) -> Self {
        let (storage, layout) = span.into_parts();
        let arena = storage.cast::<super::Arena>();
        // SAFETY: the unpublished span is aligned and contains this layout and its backing.
        unsafe { super::Arena::initialize(arena, layout, memory) };
        Self(arena, ThreadBound::NEW)
    }

    pub(in crate::runtime::heap) fn owner(&self) -> super::Owner {
        super::Owner(self.0)
    }
}

impl Drop for Retained {
    fn drop(&mut self) {
        let memory = self.owner().with_state(|_, state| state.release());
        // All arena and allocator-state borrows end before reclaiming the backing.
        drop(memory);
    }
}

const _: () = assert!(size_of::<Retained>() == size_of::<usize>());
