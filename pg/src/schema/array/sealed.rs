use crate::schema::array::{Array, Element};
use o3::alloc::array;
use std::mem::MaybeUninit;

pub(super) fn collect<'r, T: Element<'r>>(
    source: Array<'r, T>,
) -> Result<array::raw::Block<T::Owned, usize>, crate::Error> {
    let storage = array::raw::Block::<MaybeUninit<T::Owned>, usize>::try_new(source.len(), ())
        .map_err(crate::Error::Allocation)?;
    let values = Array::<T::Owned>::new(source.bytes, source.len()).into_iter();
    // SAFETY: the array iterator yields exactly its declared count on success
    // and returns a trailing-byte error before exhaustion. Any error ends the fill.
    unsafe { storage.try_fill(values) }
}
