use crate::{api::Static, sys::Binder};

pub(super) trait Value {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error>;
}

impl<T: Value + ?Sized> Value for &T {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        T::bind(*self, binder, index)
    }
}

impl<T: Value> Value for Option<T> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        match self {
            Some(value) => value.bind(binder, index),
            None => binder.bind_null(index),
        }
    }
}

impl Value for i32 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_integer(index, i64::from(*self))
    }
}

impl Value for i64 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_integer(index, *self)
    }
}

impl Value for u64 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        if *self > i64::MAX as u64 {
            return Err(crate::Error::ParameterU64 { value: *self });
        }
        binder.bind_integer(index, *self as i64)
    }
}

impl Value for usize {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        if *self > i64::MAX as usize {
            return Err(crate::Error::ParameterUsize { value: *self });
        }
        binder.bind_integer(index, *self as i64)
    }
}

impl Value for f64 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_real(index, *self)
    }
}

impl Value for bool {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_integer(index, i64::from(*self))
    }
}

impl Value for str {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<true>(index, self.as_bytes())
    }
}

impl Value for String {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<true>(index, self.as_bytes())
    }
}

impl Value for [u8] {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<false>(index, self)
    }
}

impl Value for Vec<u8> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<false>(index, self.as_slice())
    }
}

impl Value for Static<str> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_static::<true>(index, Static(self.0.as_bytes()))
    }
}

impl Value for Static<[u8]> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_static::<false>(index, Static(self.0))
    }
}
