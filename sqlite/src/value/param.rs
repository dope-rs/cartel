use crate::sql;

/// what an argument of a statement may be
pub trait Param: sql::Input {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error>;
}

impl<T: Param + ?Sized> Param for &T {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        T::bind(self, to)
    }
}

impl<T: Param> Param for Option<T> {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        match self {
            Some(value) => value.bind(to),
            None => to.null(),
        }
    }
}

impl Param for str {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.text(self)
    }
}

impl Param for String {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.text(self)
    }
}

impl Param for [u8] {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.blob(self)
    }
}

impl Param for Vec<u8> {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.blob(self)
    }
}

impl Param for bool {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.integer((*self).into())
    }
}

impl Param for f32 {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.real((*self).into())
    }
}

impl Param for f64 {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.real(*self)
    }
}
