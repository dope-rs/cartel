mod class;
mod kind;
pub mod raw;

pub use class::Class;
pub use kind::Kind;

pub trait Owned: raw::Decode {
    /// Subtract newly owned payload bytes before allocation. The collector accounts for its row slots.
    fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> Result<Self, crate::Error>;
}

impl<S: raw::Scalar> Owned for S {
    fn try_own(value: Self, _: &mut usize) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

fn charge(bytes: &mut usize, required: usize) -> Result<(), crate::Error> {
    *bytes = bytes
        .checked_sub(required)
        .ok_or(crate::Error::CollectValueBytes {
            required,
            available: *bytes,
        })?;
    Ok(())
}

impl Owned for String {
    fn try_own(value: &str, bytes: &mut usize) -> Result<Self, crate::Error> {
        use o3::alloc::StrExt as _;
        charge(bytes, value.len())?;
        value
            .try_to_owned()
            .map_err(|error| crate::Error::Allocation(error.into()))
    }
}

impl Owned for Vec<u8> {
    fn try_own(value: &[u8], bytes: &mut usize) -> Result<Self, crate::Error> {
        use o3::alloc::BoxSliceExt as _;
        charge(bytes, value.len())?;
        Box::<[u8]>::try_copy(value)
            .map(Vec::from)
            .map_err(|error| crate::Error::Allocation(error.into()))
    }
}

impl<R: Owned> Owned for Option<R> {
    fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> Result<Self, crate::Error> {
        value.map(|value| R::try_own(value, bytes)).transpose()
    }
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
        Arena::new(self.storage)
    }

    pub(crate) fn retain<R: raw::Decode>(
        self,
        value: R::Borrowed<'_>,
    ) -> Result<R::Borrowed<'rows>, crate::Error> {
        R::retain(value, &mut raw::Retainer::<()>::new(self, 1)?)
    }
}
