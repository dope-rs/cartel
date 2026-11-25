use std::{mem, num};

#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct Registry {
    pub(in crate::schema) ltree: Option<num::NonZero<u32>>,
}

const _: () = assert!(mem::size_of::<Registry>() == mem::size_of::<u32>());
const _: () = assert!(mem::align_of::<Registry>() == mem::align_of::<u32>());
