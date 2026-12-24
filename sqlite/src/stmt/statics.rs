use crate::{sql, value};

/// an argument that stands as long as the program: SQLite reads it where it lies
pub struct Static<T: ?Sized + 'static>(pub &'static T);

impl<T: sql::Input + ?Sized> sql::Input for Static<T> {
    type Base = T::Base;
    type Null = T::Null;
}

impl value::Param for Static<str> {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.fixed::<true>(self.0.as_bytes())
    }
}

impl value::Param for Static<[u8]> {
    fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
        to.fixed::<false>(self.0)
    }
}
