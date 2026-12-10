use crate::schema::retained::Input;
use cartel_core::Bytes;
use o3::{
    alloc,
    base::marker::ThreadBound,
    buffer::{self, storage},
    mem::rc,
};
use std::{num::NonZero, str};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Value<S>((S, ThreadBound));

impl From<String> for Value<String> {
    fn from(text: String) -> Self {
        Self((text, ThreadBound::NEW))
    }
}

impl<'a> From<&'a str> for Value<&'a str> {
    fn from(text: &'a str) -> Self {
        Self((text, ThreadBound::NEW))
    }
}

impl Value<[u8; 36]> {
    pub(crate) fn hex(bytes: &[u8; 16]) -> Self {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut ascii = [b'-'; 36];
        let mut at = 0;
        for (i, &byte) in bytes.iter().enumerate() {
            at += usize::from(matches!(i, 4 | 6 | 8 | 10));
            ascii[at] = HEX[usize::from(byte >> 4)];
            ascii[at + 1] = HEX[usize::from(byte & 15)];
            at += 2;
        }
        Self((ascii, ThreadBound::NEW))
    }
}

impl Value<String> {
    pub(crate) fn try_share(&mut self) -> Result<Value<storage::Shared>, alloc::Exhausted> {
        // SAFETY: admission takes the vector on success and leaves it intact on failure.
        let bytes = storage::Shared::try_from(unsafe { self.0.0.as_mut_vec() })?;
        Ok(Value((bytes, ThreadBound::NEW)))
    }
}

impl Value<storage::Shared> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self((self.0.0.try_clone()?, ThreadBound::NEW)))
    }
}

impl<'p, 'd> Value<Bytes<'p, 'd>> {
    pub(crate) fn project(input: Input<'_, 'p, 'd, &str>) -> Result<Self, rc::Error> {
        let Some(length) = NonZero::new(input.value.len() as u32) else {
            return Ok(Self((Bytes::default(), ThreadBound::NEW)));
        };
        let start = input.value.as_ptr().addr() - input.source.as_ptr().addr();
        // SAFETY: the decoder borrowed this field from the same u32-bounded wire payload.
        let field = unsafe { buffer::raw::Input::from_parts(input.source, (start, length)) };
        Ok(Self((Bytes::try_project(field)?, ThreadBound::NEW)))
    }

    pub(crate) fn try_owned<T: From<Value<storage::Shared>>, R: From<Self>>(
        self,
    ) -> Result<T, (R, storage::AllocError)> {
        let bytes = self
            .0
            .0
            .try_own()
            .map_err(|(source, error)| (R::from(Self((source, ThreadBound::NEW))), error))?;
        Ok(T::from(Value((bytes, ThreadBound::NEW))))
    }
}

impl<S: AsRef<[u8]>> Value<S> {
    pub(crate) fn as_str(&self) -> &str {
        // SAFETY: constructors retain validated UTF-8 or transfer its immutable storage.
        unsafe { str::from_utf8_unchecked(self.0.0.as_ref()) }
    }
}
