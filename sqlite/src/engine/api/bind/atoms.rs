use crate::{api::Static, sys::Binder};

pub trait ToSql {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error>;
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        T::bind(*self, binder, index)
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        match self {
            Some(value) => value.bind(binder, index),
            None => binder.bind_null(index),
        }
    }
}

impl ToSql for f32 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_real(index, f64::from(*self))
    }
}

impl ToSql for f64 {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_real(index, *self)
    }
}

impl ToSql for bool {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_integer(index, i64::from(*self))
    }
}

impl ToSql for str {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<true>(index, self.as_bytes())
    }
}

impl ToSql for String {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<true>(index, self.as_bytes())
    }
}

impl ToSql for [u8] {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<false>(index, self)
    }
}

impl ToSql for Vec<u8> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_bytes::<false>(index, self.as_slice())
    }
}

impl ToSql for Static<str> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_static::<true>(index, Static(self.0.as_bytes()))
    }
}

impl ToSql for Static<[u8]> {
    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        binder.bind_static::<false>(index, Static(self.0))
    }
}
