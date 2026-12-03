use o3::buffer::storage::Shared;
use o3::buffer::{resident, storage};
use o3::mem::rc;

use std::ops;

use cartel_core::reply::retain;

/// Driver-retained Redis bytes whose clones and slices remain zero-copy.
pub struct Bytes<'arena, 'region> {
    inner: Shared<resident::State<'region>>,
    credit: Option<retain::Bytes<'arena, 'region>>,
}

impl<'arena, 'region> Bytes<'arena, 'region> {
    pub(crate) fn new(
        inner: Shared<resident::State<'region>>,
        credit: Option<retain::Bytes<'arena, 'region>>,
    ) -> Self {
        let credit = credit.filter(|_| !inner.is_empty());
        Self { inner, credit }
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            inner: self.inner.try_clone()?,
            credit: self
                .credit
                .as_ref()
                .map(retain::Bytes::try_clone)
                .transpose()?,
        })
    }

    pub fn try_owned(self) -> Result<storage::Shared, Self> {
        match self.inner.try_owned() {
            Ok(bytes) => Ok(bytes),
            Err(inner) => Err(Self { inner, ..self }),
        }
    }
}

impl AsRef<[u8]> for Bytes<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        self.inner.as_ref()
    }
}

impl ops::Deref for Bytes<'_, '_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}
