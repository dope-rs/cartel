use crate::{row, value};
use std::marker;

pub struct Array<'l, T> {
    fields: row::Fields<'l>,
    count: usize,
    item: marker::PhantomData<T>,
}

impl<T> Copy for Array<'_, T> {}
impl<T> Clone for Array<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'l, T: row::Read> Array<'l, T> {
    pub(super) fn new(count: usize, rest: &'l [u8]) -> Result<Self, value::Cause> {
        if count > rest.len() / 4 {
            return Err(value::Cause::Short);
        }
        let fields = row::Fields(rest);
        if count == 0 {
            fields.end()?;
        }
        Ok(Self {
            fields,
            count,
            item: marker::PhantomData,
        })
    }
}

impl<'l, T: row::Read<Parts: row::Cell>> Iterator for Array<'l, T> {
    type Item = Result<T::View<'l>, value::Cause>;
    fn next(&mut self) -> Option<Self::Item> {
        use crate::row::Cell;
        self.count = self.count.checked_sub(1)?;
        Some(T::Parts::item(&mut self.fields).and_then(|parts| {
            if self.count == 0 {
                self.fields.end()?;
            }
            Ok(T::view(parts))
        }))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.count, Some(self.count))
    }
}

impl<T: row::Read<Parts: row::Cell>> ExactSizeIterator for Array<'_, T> {}
