use crate::protocol::parser::{
    self,
    frame::{self, Array},
};
use std::{iter, marker::PhantomData, ptr};

#[derive(Clone, Copy)]
pub struct Iter<'a, 's, 'd, K> {
    pub(super) source: ptr::NonNull<Array<'s, 'd>>,
    pub(super) cursor: parser::Cursor<K>,
    pub(super) borrow: PhantomData<&'a Array<'s, 'd>>,
}

impl<'a, K: frame::raw::Read> Iterator for Iter<'a, '_, '_, K> {
    type Item = K::Item<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(K::read(frame::raw::pop(self)?))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.cursor.size_hint()
    }
}
impl<K: frame::raw::Read> ExactSizeIterator for Iter<'_, '_, '_, K> {}
impl<K: frame::raw::Read> iter::FusedIterator for Iter<'_, '_, '_, K> {}
