use o3::buffer::{bytes::scope, resident, storage};
use o3::mem::rc;

use std::ops;

use cartel_core::reply::retain;

use crate::{
    protocol::parser::frame,
    value::{self, reply},
};

/// Driver-retained Redis bytes whose clones and slices remain zero-copy.
pub struct Bytes<'arena, 'region> {
    inner: resident::Shared<'region>,
    credit: Option<retain::Bytes<'arena, 'region>>,
}

impl<'arena, 'region> Bytes<'arena, 'region> {
    pub(crate) fn new(
        inner: resident::Shared<'region>,
        credit: Option<retain::Bytes<'arena, 'region>>,
    ) -> Self {
        let credit = credit.filter(|_| !inner.is_empty());
        Self { inner, credit }
    }

    pub fn try_decode<'s, const TYPE_NAME: bool, const ID: u8>(
        reply: value::Reply<'s, 'arena, 'region, ID>,
    ) -> Result<Self, reply::Failure<crate::Error<'region, ID>, Self>> {
        scope::Owner::with((), |token| {
            frame::Wire::new(reply, token).bytes::<TYPE_NAME>()
        })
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

    #[inline]
    pub fn try_owned(self) -> Result<storage::Shared, Self> {
        match self.inner.try_owned() {
            Ok(bytes) => Ok(bytes),
            Err(inner) => Err(Self { inner, ..self }),
        }
    }
}

impl AsRef<[u8]> for Bytes<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        self.inner.as_slice()
    }
}

impl ops::Deref for Bytes<'_, '_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.inner.as_slice()
    }
}
