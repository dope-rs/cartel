use crate::schema::retained::Input;
use cartel_core::Text;
use o3::{alloc, base::marker::ThreadBound, buffer::storage, mem::rc};
use std::ops;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Value<S>((S, ThreadBound));

impl<S: ops::Deref<Target = str>> From<S> for Value<S> {
    fn from(text: S) -> Self {
        Self((text, ThreadBound::NEW))
    }
}

impl Value<String> {
    pub(crate) fn try_share(&mut self) -> Result<Value<storage::Str>, alloc::Exhausted> {
        Ok(Value::from(storage::Str::try_from(&mut self.0.0)?))
    }
}

impl Value<storage::Str> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self::from(self.0.0.try_clone()?))
    }
}

impl<'p, 'd> Value<Text<'p, 'd>> {
    pub(crate) fn project(input: Input<'_, 'p, 'd, &str>) -> Result<Self, rc::Error> {
        let Some(field) = input.source.try_text(input.value)? else {
            unreachable!("field")
        };
        Ok(Self::from(field))
    }

    pub(crate) fn try_owned<T: From<Value<storage::Str>>, R: From<Self>>(
        self,
    ) -> Result<T, (R, storage::AllocError)> {
        let bytes = self
            .0
            .0
            .try_own()
            .map_err(|(source, error)| (R::from(Self::from(source)), error))?;
        Ok(T::from(Value::from(bytes)))
    }
}

impl<S: ops::Deref<Target = str>> Value<S> {
    pub(crate) fn as_str(&self) -> &str {
        &self.0.0
    }
}
