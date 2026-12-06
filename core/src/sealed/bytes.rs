use crate::reply::retain;
use o3::buffer::{self, resident, storage, storage::Shared};
use o3::mem::rc;
use std::{num::NonZero, ops};

/// Immutable reply bytes retaining their driver's admission.
#[derive(Default)]
pub struct Bytes<'arena, 'region> {
    inner: Shared<resident::State<'region>>,
    credit: Option<retain::Bytes<'arena, 'region>>,
}

impl<'arena, 'region> Bytes<'arena, 'region> {
    pub fn new(
        inner: Shared<resident::State<'region>>,
        credit: Option<retain::Bytes<'arena, 'region>>,
    ) -> Self {
        let credit = if inner.is_empty() { None } else { credit };
        Self { inner, credit }
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            inner: self.inner.try_clone()?,
            credit: self.try_credit()?,
        })
    }

    pub fn try_project<Offset: buffer::raw::Length>(
        input: buffer::raw::Input<&Self, (Offset, NonZero<u32>)>,
    ) -> Result<Self, rc::Error> {
        let (source, (start, length)) = input.into_parts();
        // SAFETY: the input binds this positive extent to the unchanged source.
        unsafe { source.try_share(start.into_usize(), length) }
    }

    /// # Safety
    /// The positive extent at `start` must lie within this owner's visible bytes.
    unsafe fn try_share(&self, start: usize, length: NonZero<u32>) -> Result<Self, rc::Error> {
        let view = unsafe {
            let view = buffer::raw::Source::view(&self.inner, start..start + length.get() as usize);
            buffer::raw::Source::nonempty(view)
        };
        Ok(Self {
            inner: buffer::raw::Segment::try_share(&view)?,
            credit: self.try_credit()?,
        })
    }

    pub fn project(input: buffer::raw::Input<Self, (u32, NonZero<u32>)>) -> Self {
        let (mut source, (start, length)) = input.into_parts();
        let start = start as usize;
        // SAFETY: the admitted start and positive length select this owner's backing.
        buffer::raw::Store::restrict(unsafe {
            buffer::raw::Input::from_parts(&mut source.inner, start..start + length.get() as usize)
        });
        source
    }

    fn try_credit(&self) -> Result<Option<retain::Bytes<'arena, 'region>>, rc::Error> {
        self.credit
            .as_ref()
            .map(retain::Bytes::try_clone)
            .transpose()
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
