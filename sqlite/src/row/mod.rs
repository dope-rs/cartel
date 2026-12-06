mod class;
mod kind;
pub mod raw;

pub use class::Class;
pub use kind::Kind;

pub(crate) trait Owned: raw::Decode {
    fn try_own(value: Self::Borrowed<'_>) -> Result<Self, crate::Error>;
}

impl Owned for i64 {
    fn try_own(value: i64) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

impl Owned for Vec<u8> {
    fn try_own(value: &[u8]) -> Result<Self, crate::Error> {
        use o3::alloc::BoxSliceExt as _;

        Box::<[u8]>::try_copy(value)
            .map(Vec::from)
            .map_err(|error| crate::Error::Allocation(error.into()))
    }
}

enum Presence {
    Null,
    Value,
}

/// Exclusive retained-result backing issued by one connection.
pub struct Arena<'rows> {
    storage: &'rows mut crate::runtime::raw::Span,
}

impl<'rows> Arena<'rows> {
    pub(crate) fn new(storage: &'rows mut crate::runtime::raw::Span) -> Self {
        Self { storage }
    }

    pub fn reborrow(&mut self) -> Arena<'_> {
        Arena {
            storage: self.storage,
        }
    }
}
