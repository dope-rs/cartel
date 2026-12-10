use crate::{row, runtime};
use std::{marker, mem, ptr, result, slice, str};

pub struct Retainer<'arena, T: Copy> {
    base: ptr::NonNull<u8>,
    len: usize,
    back: usize,
    items: usize,
    owner: marker::PhantomData<(&'arena mut runtime::raw::Span, T)>,
}

impl<'arena, T: Copy> Retainer<'arena, T> {
    pub(crate) fn new(
        storage: row::Arena<'arena>,
        items: usize,
    ) -> result::Result<Self, crate::Error> {
        let required = mem::align_of::<T>();
        let limit = runtime::raw::Span::ALIGNMENT;
        if required > limit {
            return Err(crate::Error::RowLayout {
                required,
                available: limit,
            });
        }
        Ok(Self {
            base: storage.storage.base(),
            len: 0,
            back: storage.storage.len(),
            items,
            owner: marker::PhantomData,
        })
    }

    pub(crate) fn text(&mut self, value: &str) -> result::Result<&'arena str, crate::Error> {
        let bytes = self.bytes(value.as_bytes())?;
        // SAFETY: bytes retains an exact copy of the valid UTF-8 source in this arena.
        Ok(unsafe { str::from_utf8_unchecked(bytes) })
    }

    fn row_bytes(&self) -> usize {
        self.len * mem::size_of::<T>()
    }

    pub(crate) fn bytes(&mut self, value: &[u8]) -> result::Result<&'arena [u8], crate::Error> {
        let required = value.len();
        let left = self.back - self.row_bytes();
        if required > left {
            return Err(crate::Error::CollectValueBytes {
                required,
                available: left,
            });
        }
        let start = self.back - required;
        self.back = start;
        let target: &mut [mem::MaybeUninit<u8>] =
            unsafe { slice::from_raw_parts_mut(self.base.as_ptr().add(start).cast(), required) };
        Ok(target.write_copy_of_slice(value))
    }

    /// A checked scan credit admits each push, so the next row count fits usize.
    /// Each write keeps the typed prefix within the remaining backing.
    pub(crate) fn push(&mut self, value: T) -> result::Result<(), crate::Error> {
        let size = mem::size_of::<T>();
        let required = self.len + 1;
        if required > self.items {
            return Err(crate::Error::CollectRows {
                required,
                available: self.items,
            });
        }
        let offset = self.row_bytes();
        let left = self.back - offset;
        if size > left {
            return Err(crate::Error::CollectRowBytes {
                required: size,
                available: left,
            });
        }
        unsafe { self.base.as_ptr().add(offset).cast::<T>().write(value) };
        self.len = required;
        Ok(())
    }

    pub(crate) fn finish(self) -> &'arena [T] {
        unsafe { slice::from_raw_parts(self.base.cast::<T>().as_ptr(), self.len) }
    }
}

const _: () = assert!(mem::size_of::<Retainer<'_, u64>>() == 4 * mem::size_of::<usize>());
