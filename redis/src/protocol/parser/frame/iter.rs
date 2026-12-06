use crate::protocol::parser::{
    self,
    frame::{self, Array, Bulk, Maybe, Scored},
};
use std::{iter, marker::PhantomData, ptr};

#[derive(Clone, Copy)]
pub struct Iter<'a, 's, 'd, K> {
    pub(super) source: ptr::NonNull<Array<'s, 'd>>,
    pub(super) cursor: parser::Cursor<K>,
    pub(super) borrow: PhantomData<&'a Array<'s, 'd>>,
}

impl<K> Iter<'_, '_, '_, K> {
    pub(crate) fn remaining(&self) -> u32 {
        self.cursor.remaining()
    }
}

impl<'a, const W: usize> Iterator for Iter<'a, '_, '_, Bulk<W>> {
    type Item = [&'a [u8]; W];

    fn next(&mut self) -> Option<Self::Item> {
        let (source, next) = frame::raw::pop(self)?;
        let spans = source.nodes.bulks::<W>(next);
        Some(spans.map(|span| source.slice(span)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, Maybe> {
    type Item = Option<&'a [u8]>;

    fn next(&mut self) -> Option<Self::Item> {
        let (source, next) = frame::raw::pop(self)?;
        let [value] = source.optionals::<1>(next);
        Some(value)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}
impl<K> ExactSizeIterator for Iter<'_, '_, '_, K> where Self: Iterator {}
impl<K> iter::FusedIterator for Iter<'_, '_, '_, K> where Self: Iterator {}

impl<'a> Iterator for Iter<'a, '_, '_, Scored> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        let (source, next) = frame::raw::pop(self)?;
        let (span, score) = source.nodes.scored(next);
        Some((source.slice(span), score))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, Scored<true>> {
    type Item = (&'a str, f64);

    fn next(&mut self) -> Option<Self::Item> {
        frame::raw::next_text(self)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}
