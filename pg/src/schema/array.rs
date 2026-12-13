use o3::alloc;
use std::{marker, mem, ops};

use crate::protocol::value::{decode, encode};
use crate::protocol::{Length, Reason, Wire};
use crate::schema::{Field, desc};

pub(crate) trait Kind:
    crate::expr::Item + for<'row> Field<View<'row>: Element<'row, Owned = Self>>
{
    const ARRAY: desc::Target;
    const ELEMENT: decode::ArrayElement;
}

impl<T> Kind for T
where
    T: encode::Element + crate::expr::Item + for<'row> Field<View<'row>: Element<'row, Owned = T>>,
{
    const ARRAY: desc::Target = desc::Target::Exact(T::ARRAY_OID);
    const ELEMENT: decode::ArrayElement = decode::ArrayElement::Exact(T::OID);
}

impl Kind for String {
    const ARRAY: desc::Target = desc::Target::StringArray;
    const ELEMENT: decode::ArrayElement = decode::ArrayElement::String;
}

impl Kind for Option<String> {
    const ARRAY: desc::Target = String::ARRAY;
    const ELEMENT: decode::ArrayElement = String::ELEMENT;
}

pub struct Array<'row, T> {
    bytes: Wire<'row>,
    len: usize,
    marker: marker::PhantomData<T>,
}

impl<T> Copy for Array<'_, T> {}

impl<T> Clone for Array<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'row, T> Array<'row, T>
where
    T: Element<'row>,
{
    pub(crate) const fn new(bytes: Wire<'row>, len: usize) -> Self {
        Self {
            bytes,
            len,
            marker: marker::PhantomData,
        }
    }

    pub fn try_collect(mut self) -> Result<Vec<T::Owned>, crate::Error> {
        use o3::alloc::array::raw::{Block, Fill};

        let storage = Block::try_new(self.len, ()).map_err(crate::Error::Allocation)?;
        let mut fill = Fill::new(storage);
        let values = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let value = T::Owned::__read(&mut self.bytes)?;
                    vacant.insert(value)
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        finish(self.bytes)?;
        Ok(values.into_vec())
    }

    pub const fn len(self) -> usize {
        self.len
    }

    pub const fn is_empty(self) -> bool {
        self.len == 0
    }
}

pub struct Iter<'row, T> {
    bytes: Option<Wire<'row>>,
    remaining: usize,
    marker: marker::PhantomData<T>,
}

impl<'row, T> Iterator for Iter<'row, T>
where
    T: Element<'row>,
{
    type Item = Result<T, crate::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let bytes = self.bytes.as_mut()?;
        if self.remaining == 0 {
            let result = finish(*bytes).err().map(Err);
            self.bytes = None;
            return result;
        }
        self.remaining -= 1;
        let element = T::__read(bytes);
        if element.is_err() {
            self.bytes = None;
        }
        Some(element)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let upper = if self.bytes.is_some() {
            self.remaining.checked_add(1)
        } else {
            Some(0)
        };
        (0, upper)
    }
}

const _: () = assert!(mem::size_of::<Iter<'static, i32>>() == 3 * mem::size_of::<usize>());

impl<'row, T> IntoIterator for Array<'row, T>
where
    T: Element<'row>,
{
    type Item = Result<T, crate::Error>;
    type IntoIter = Iter<'row, T>;

    fn into_iter(self) -> Self::IntoIter {
        Iter {
            bytes: Some(self.bytes),
            remaining: self.len,
            marker: marker::PhantomData,
        }
    }
}

#[doc(hidden)]
pub trait Element<'row>: Sized {
    type Owned: Element<'row>;
    const NULL: Result<Self, crate::Error> = Err(crate::Error::Protocol(Reason::ArrayNull));

    fn __read(bytes: &mut Wire<'row>) -> Result<Self, crate::Error> {
        let Some((head, tail)) = bytes.split_array::<4>() else {
            return Err(crate::Error::Protocol(Reason::ArrayLength {
                actual: bytes.length(),
            }));
        };
        let len = i32::from_be_bytes(*head);
        *bytes = tail;
        if len == -1 {
            return Self::NULL;
        }
        let Ok(len) = u32::try_from(len) else {
            return Err(crate::Error::Protocol(Reason::NegativeArrayLength {
                actual: len,
            }));
        };
        let Some((head, tail)) = bytes.split_at(len as usize) else {
            return Err(crate::Error::Protocol(Reason::ArrayBytes {
                actual: bytes.length(),
                required: Length::from_u32(len),
            }));
        };
        *bytes = tail;
        Ok(Self::__value(head)?)
    }

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError>;
}

#[doc(hidden)]
#[derive(Debug)]
pub enum ValueError {
    I32Width(Length),
    I64Width(Length),
    Text(crate::protocol::TextError),
    Allocation(alloc::Exhausted),
}

impl From<ValueError> for crate::Error {
    fn from(error: ValueError) -> Self {
        match error {
            ValueError::I32Width(actual) => Self::Protocol(Reason::ArrayI32Width { actual }),
            ValueError::I64Width(actual) => Self::Protocol(Reason::ArrayI64Width { actual }),
            ValueError::Text(error) => Self::Protocol(Reason::ArrayTextUtf8 {
                valid: error.valid,
                error: error.error,
            }),
            ValueError::Allocation(error) => Self::Allocation(error.into()),
        }
    }
}

fn finish(bytes: Wire<'_>) -> Result<(), crate::Error> {
    if bytes.is_empty() {
        Ok(())
    } else {
        Err(crate::Error::Protocol(Reason::ArrayTrailing {
            actual: bytes.length(),
        }))
    }
}

impl<'row> Element<'row> for i32 {
    type Owned = Self;

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError> {
        let Ok(value) = bytes.as_slice().try_into() else {
            return Err(ValueError::I32Width(bytes.length()));
        };
        Ok(Self::from_be_bytes(value))
    }
}

impl<'row> Element<'row> for i64 {
    type Owned = Self;

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError> {
        let Ok(value) = bytes.as_slice().try_into() else {
            return Err(ValueError::I64Width(bytes.length()));
        };
        Ok(Self::from_be_bytes(value))
    }
}

impl<'row> Element<'row> for &'row str {
    type Owned = String;

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError> {
        bytes
            .try_text()
            .map(|text| text.as_str())
            .map_err(ValueError::Text)
    }
}

impl<'row> Element<'row> for String {
    type Owned = Self;

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError> {
        alloc::Global
            .try_string(<&str>::__value(bytes)?)
            .map_err(ValueError::Allocation)
    }
}

impl<'row, T: Element<'row>> Element<'row> for Option<T> {
    type Owned = Option<T::Owned>;
    const NULL: Result<Self, crate::Error> = Ok(None);

    fn __value(bytes: Wire<'row>) -> Result<Self, ValueError> {
        T::__value(bytes).map(Some)
    }
}
