use crate::api::{bind::atoms, stmt};
use std::{mem, result};

#[repr(transparent)]
pub struct Bound<const OFFSET: bool>(i64);

impl<const OFFSET: bool> Bound<OFFSET> {
    pub const fn new(value: i64) -> Self {
        Self(value)
    }
}

impl<const OFFSET: bool> atoms::Value for Bound<OFFSET> {
    fn bind<'value>(
        &'value self,
        binder: &mut stmt::Binder<'_, 'value>,
        index: i32,
    ) -> result::Result<(), crate::Error> {
        if self.0 < 0 {
            return Err(if OFFSET {
                crate::Error::NegativeOffset { value: self.0 }
            } else {
                crate::Error::NegativeLimit { value: self.0 }
            });
        }
        binder.bind_integer(index, self.0)
    }
}

const _: () = {
    assert!(mem::size_of::<Bound<false>>() == mem::size_of::<i64>());
    assert!(mem::size_of::<Bound<true>>() == mem::size_of::<i64>());
};
