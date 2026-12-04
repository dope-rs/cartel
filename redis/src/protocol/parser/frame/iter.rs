use crate::protocol::parser::{
    self,
    frame::{Array, Bulk, Maybe, Scored},
    storage,
};
use std::{iter, mem::MaybeUninit, ptr, str};

pub struct Iter<'a, 's, 'd, K> {
    pub(super) source: &'a MaybeUninit<ptr::NonNull<Array<'s, 'd>>>,
    pub(super) cursor: storage::Cursor<K>,
}

impl<'a, 's, 'd, K> Iter<'a, 's, 'd, K> {
    fn pop(&mut self) -> Option<(&'a Array<'s, 'd>, &mut parser::Key<parser::Occupied>)> {
        let next = self.cursor.pop()?;
        // SAFETY: a positive cursor is issued with the address of this live Array.
        Some((unsafe { self.source.assume_init().as_ref() }, next))
    }

    pub(crate) fn remaining(&self) -> u32 {
        self.cursor.remaining()
    }
}

impl<'a, const W: usize> Iterator for Iter<'a, '_, '_, Bulk<W>> {
    type Item = [&'a [u8]; W];

    fn next(&mut self) -> Option<Self::Item> {
        let (source, next) = self.pop()?;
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
        let (source, next) = self.pop()?;
        let [span] = source.nodes.optionals::<1>(next);
        Some(span.map(|span| source.slice(span)))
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
        let (source, next) = self.pop()?;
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
        let (source, next) = self.pop()?;
        let (span, score) = source.nodes.scored(next);
        // SAFETY: construction validated every member of this unchanged frame.
        Some((
            unsafe { str::from_utf8_unchecked(source.slice(span)) },
            score,
        ))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}
