use crate::protocol::parser::frame::{Reader, record};
use std::{iter, marker::PhantomData, num::NonZero};

#[derive(Clone, Copy)]
pub struct Iter<'a, 's, 'd, K> {
    reader: Option<Reader<'a, 's, 'd>>,
    kind: PhantomData<K>,
}

impl<'a, 's, 'd, K> Iter<'a, 's, 'd, K> {
    pub(super) fn new(mut reader: Reader<'a, 's, 'd>, len: u32) -> Self {
        reader.cursor.state = len;
        Self {
            reader: Some(reader),
            kind: PhantomData,
        }
    }

    pub(super) fn empty() -> Self {
        Self {
            reader: None,
            kind: PhantomData,
        }
    }
}

impl<'a, K: record::Read> Iterator for Iter<'a, '_, '_, K> {
    type Item = K::Item<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let reader = self.reader.as_mut()?;
        let left = NonZero::new(reader.cursor.state)?;
        reader.cursor.state = left.get() - 1;
        Some(K::read(record::Item(reader, PhantomData)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.reader.map_or(0, |r| r.cursor.state as usize);
        (len, Some(len))
    }
}
impl<K: record::Read> ExactSizeIterator for Iter<'_, '_, '_, K> {}
impl<K: record::Read> iter::FusedIterator for Iter<'_, '_, '_, K> {}
