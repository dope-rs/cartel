pub mod deadline;
pub mod frame;
pub mod memory;
pub mod queue;
pub mod sql;

pub use dope_fiber::reply;

use o3::buffer::{
    self, resident,
    storage::{self, Shared, Str},
};
use o3::depot::queue::pool::fair::credit;
use o3::mem::rc;
use reply::retain;
use std::ops;

type Resident<'region> = Shared<resident::State<'region>>;
type Credit<'arena, 'region> = credit::DataEdge<'arena, 'region, retain::Wake<'region>, true>;

pub struct Text<'arena, 'region> {
    inner: Str<Resident<'region>>,
    credit: Option<Credit<'arena, 'region>>,
}

impl ops::Deref for Text<'_, '_> {
    type Target = str;

    fn deref(&self) -> &str {
        &self.inner
    }
}

impl Text<'_, '_> {
    pub fn try_own(self) -> Result<Str, (Self, storage::AllocError)> {
        let Self { inner, credit } = self;
        match Str::try_from(inner) {
            Ok(text) => Ok(text),
            Err(cause) => {
                let (inner, error) = cause.into_parts();
                Err((Self { inner, credit }, error))
            }
        }
    }
}

/// Immutable reply bytes retaining their driver's admission.
#[derive(Default)]
pub struct Bytes<'arena, 'region> {
    inner: Resident<'region>,
    credit: Option<Credit<'arena, 'region>>,
}

impl<'arena, 'region> Bytes<'arena, 'region> {
    pub fn new(inner: Resident<'region>, credit: Option<Credit<'arena, 'region>>) -> Self {
        let credit = if inner.is_empty() { None } else { credit };
        Self { inner, credit }
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            inner: self.inner.try_clone()?,
            credit: self.try_credit()?,
        })
    }

    pub fn try_project(&self, range: ops::Range<usize>) -> Result<Option<Self>, rc::Error> {
        let Some(view) = buffer::View::new(&self.inner).get(range) else {
            return Ok(None);
        };
        let Ok(view) = storage::NonEmpty::try_new(view) else {
            return Ok(Some(Self::default()));
        };
        Ok(Some(Self {
            inner: view.try_retain()?.into_storage(),
            credit: self.try_credit()?,
        }))
    }

    pub fn try_text(&self, text: &str) -> Result<Option<Text<'arena, 'region>>, rc::Error> {
        let Some(inner) = Str::<Resident<'region>>::try_select(&self.inner, text)? else {
            return Ok(None);
        };
        let credit = if text.is_empty() {
            None
        } else {
            self.try_credit()?
        };
        Ok(Some(Text { inner, credit }))
    }

    pub fn project(mut self, range: ops::Range<usize>) -> Option<Self> {
        let view = buffer::raw::Input::try_select(&mut self.inner, range).ok()?;
        if view.as_parts().1.is_empty() {
            return Some(Self::default());
        }
        buffer::raw::Store::restrict(view);
        Some(self)
    }

    fn try_credit(&self) -> Result<Option<Credit<'arena, 'region>>, rc::Error> {
        self.credit.as_ref().map(Credit::try_clone).transpose()
    }

    pub fn try_owned(self) -> Result<storage::Shared, Self> {
        match self.inner.try_owned() {
            Ok(bytes) => Ok(bytes),
            Err(inner) => Err(Self { inner, ..self }),
        }
    }

    pub fn try_own(self) -> Result<storage::Shared, (Self, storage::AllocError)> {
        <Shared>::try_from(self.inner).map_err(|cause| {
            let (inner, error) = cause.into_parts();
            (Self { inner, ..self }, error)
        })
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
