use crate::{
    protocol::parser::{
        self,
        frame::{
            self, Array, Bulk, Exact, Iter, Maybe, ReplyNode, Row, Scored, reply::sealed::items,
        },
        storage,
    },
    value::{list, reply::Decode},
};
use fault::Payload as _;
use o3::mem::{Rejected, slot};
use std::{marker, mem, ops::ControlFlow, ptr::NonNull, str};

pub(in crate::protocol::parser::frame) mod fault;
mod shape;

pub(super) use shape::Shape;

/// A retained child array carrying its validated row form.
pub struct Groups<'s, 'arena, 'region, const W: usize, K = Bulk<W>> {
    pub(super) owner: Result<ReplyNode<'s, 'arena, 'region>, K>,
    pub(super) source: NonNull<Array<'s, 'region>>,
    pub(super) cursor: parser::Cursor<K>,
}

impl<'s, 'a, 'region, const W: usize, K> Groups<'s, 'a, 'region, W, K> {
    fn reshape<const N: usize, T>(self, count: u32) -> Result<Groups<'s, 'a, 'region, N, T>, K> {
        Ok(Groups {
            owner: Ok(self.owner?),
            source: self.source,
            cursor: parser::Cursor {
                next: self.cursor.next,
                remaining: count,
                state: marker::PhantomData,
            },
        })
    }

    pub fn len(&self) -> usize {
        self.cursor.remaining as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> Iter<'_, 's, 'region, K>
    where
        K: Copy,
    {
        Iter {
            source: self.source,
            cursor: self.cursor,
            borrow: marker::PhantomData,
        }
    }
}

impl<'a, 's, 'region, const W: usize, K> IntoIterator for &'a Groups<'s, '_, 'region, W, K>
where
    K: Copy,
    Iter<'a, 's, 'region, K>: Iterator,
{
    type Item = <Iter<'a, 's, 'region, K> as Iterator>::Item;
    type IntoIter = Iter<'a, 's, 'region, K>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'s, 'arena, 'region, N>, Rejected<Self, storage::Length>> {
        let (batch, first) = frame::raw::take_exact::<N>(self)?;
        Ok(Exact { batch, first })
    }

    pub fn try_chunks<const N: usize>(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, N>, Rejected<Self, storage::Length>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.len();
        if !actual.is_multiple_of(N) {
            return Err(Rejected::new(self, storage::Length { width: N, actual }));
        }
        let Ok(groups) = self.reshape((actual / N) as u32);
        Ok(groups)
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 2, Scored> {
    pub fn try_text(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, 2, Scored<true>>, Rejected<Self, (usize, str::Utf8Error)>>
    {
        for (index, (member, _)) in self.iter().enumerate() {
            if let Err(error) = str::from_utf8(member) {
                return Err(Rejected::new(self, (index, error)));
            }
        }
        let count = self.cursor.remaining;
        let Ok(groups) = self.reshape(count);
        Ok(groups)
    }
}

impl<'s, 'arena, 'region, const W: usize> Groups<'s, 'arena, 'region, W> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        let count = self.cursor.remaining * W as u32;
        let Ok(groups) = self.reshape(count);
        groups
    }

    pub fn first<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ControlFlow<slot::Occupied<'p, Self>, Row<'p, 's, 'arena, 'region, W>> {
        let cursor = self.cursor;
        frame::raw::next_row(slot::raw::Vacant::new(place).insert(self), cursor)
    }
}

impl Default for Groups<'_, '_, '_, 1, Maybe> {
    fn default() -> Self {
        Self {
            owner: Err(Maybe),
            source: NonNull::dangling(),
            cursor: parser::Cursor::empty(),
        }
    }
}

impl<'arena, 'region> Groups<'_, 'arena, 'region, 1, Maybe> {
    pub fn into_member(self, index: usize) -> Option<Option<crate::Bytes<'arena, 'region>>> {
        let ((batch, mut next), _) = frame::raw::optional(self, index)?;
        let array = batch.get();
        for _ in 0..index {
            array.nodes.advance(&mut next);
        }
        let node = array.nodes.advance(&mut next);
        Some(node.bulk().map(|span| batch.bytes(span)))
    }

    pub fn try_into_vec(self) -> Result<Vec<Option<crate::Bytes<'arena, 'region>>>, list::Error> {
        match frame::raw::optional(self, 0) {
            Some(((array, first), len)) => items::collect::<Maybe, _>(array, first, len),
            None => Ok(Vec::new()),
        }
    }

    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], Decode<crate::Bytes<'arena, 'region>>> {
        frame::raw::nullable_array::<N>(self).map_err(|length| Decode::ArrayLength {
            expected: length.width,
            actual: length.actual,
        })
    }
}
