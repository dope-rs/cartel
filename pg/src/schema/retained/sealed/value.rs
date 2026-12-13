use crate::schema::retained::Input;
use cartel_core::Text;
use o3::{alloc, base::marker::ThreadBound, buffer::storage, mem::rc};
use std::ops;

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

impl Value<String> {
    pub(crate) fn try_share(&mut self) -> Result<Value<storage::Str>, alloc::Exhausted> {
        let bytes = storage::Str::try_from(&mut self.0.0)?;
        Ok(Value((bytes, ThreadBound::NEW)))
    }
}

impl Value<storage::Str> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self((self.0.0.try_clone()?, ThreadBound::NEW)))
    }
}

impl<'p, 'd> Value<Text<'p, 'd>> {
    pub(crate) fn project(input: Input<'_, 'p, 'd, &str>) -> Result<Self, rc::Error> {
        let Some(field) = input.source.try_text(input.value)? else {
            unreachable!("field")
        };
        Ok(Self((field, ThreadBound::NEW)))
    }

    pub(crate) fn try_owned<T: From<Value<storage::Str>>, R: From<Self>>(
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

impl<S: ops::Deref<Target = str>> Value<S> {
    pub(crate) fn as_str(&self) -> &str {
        &self.0.0
    }
}
