use std::{marker, ptr};

/// a name with its zero
#[repr(transparent)]
pub(super) struct Name<'a>(
    ptr::NonNull<std::ffi::c_char>,
    marker::PhantomData<&'a std::ffi::CStr>,
);

impl<'a> From<&'a std::ffi::CStr> for Name<'a> {
    fn from(name: &'a std::ffi::CStr) -> Self {
        Self(ptr::NonNull::from(name).cast(), marker::PhantomData)
    }
}
