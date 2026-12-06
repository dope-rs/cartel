use cartel_core::Bytes;
use o3::base::marker::ThreadBound;
use o3::buffer::storage;
use std::str;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Value<S>(pub(crate) (S, ThreadBound));

impl Value<Bytes<'_, '_>> {
    pub(crate) fn try_owned<T: From<Value<storage::Shared>>, R: From<Self>>(
        self,
    ) -> Result<T, (R, storage::AllocError)> {
        let bytes = match self.0.0.try_owned() {
            Ok(bytes) => bytes,
            Err(source) => match storage::Shared::try_copy(&source) {
                Ok(bytes) => bytes,
                Err(error) => return Err((R::from(Self((source, ThreadBound::NEW))), error)),
            },
        };
        Ok(T::from(Value((bytes, ThreadBound::NEW))))
    }
}

impl<S: AsRef<[u8]>> Value<S> {
    pub(crate) fn as_str(&self) -> &str {
        // SAFETY: constructors retain validated UTF-8 or transfer its immutable storage.
        unsafe { str::from_utf8_unchecked(self.0.0.as_ref()) }
    }
}
