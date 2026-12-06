use crate::{
    protocol::parser::{
        self,
        frame::{self, Aggregate, Array, Bulk, Exact, Iter, Maybe, Reply, Row, Scored, reply},
        storage,
    },
    value::{
        self,
        reply::{Decode, Expectation, Failure},
    },
};
use o3::mem::{Rejected, slot};
use std::{marker, mem, ops::ControlFlow, str};

pub(in crate::protocol::parser::frame) mod fault;
mod shape;

use fault::Fault;
use shape::Shape;

/// A retained child array carrying its validated row form.
pub struct Groups<'s, 'arena, 'region, const W: usize, K = Bulk<W>> {
    pub(super) batch: frame::raw::Batch<'s, 'arena, 'region>,
    pub(super) cursor: storage::Cursor<K>,
}

impl<'s, 'arena, 'region, const W: usize, K> Groups<'s, 'arena, 'region, W, K> {
    pub fn len(&self) -> usize {
        self.cursor.remaining() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> Iter<'_, 's, 'region, K>
    where
        K: Copy,
    {
        Iter {
            source: self.batch.source(),
            cursor: self.cursor,
        }
    }
}

impl<'a, 's, 'arena, 'region, const W: usize, K> IntoIterator
    for &'a Groups<'s, 'arena, 'region, W, K>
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
        Ok(Groups {
            batch: self.batch,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: (actual / N) as u32,
                state: marker::PhantomData,
            },
        })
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
        Ok(Groups {
            batch: self.batch,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: self.cursor.remaining,
                state: marker::PhantomData,
            },
        })
    }
}

impl<'s, 'arena, 'region, const W: usize> Groups<'s, 'arena, 'region, W> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        Groups {
            batch: self.batch,
            cursor: storage::Cursor {
                next: self.cursor.next,
                remaining: self.cursor.remaining() * W as u32,
                state: marker::PhantomData,
            },
        }
    }

    pub fn first<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ControlFlow<slot::Occupied<'p, Self>, Row<'p, 's, 'arena, 'region, W>> {
        let cursor = self.cursor;
        frame::raw::next_row(slot::raw::Vacant::new(place).insert(self), cursor)
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1, Maybe> {
    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], Decode<value::Bytes<'arena, 'region>>> {
        let (stored, mut next) =
            frame::raw::exact::<N, _>(self).map_err(|length| Decode::ArrayLength {
                expected: length.width,
                actual: length.actual,
            })?;
        let spans = stored.nodes.optionals::<N>(&mut next);
        Ok(spans.map(|span| span.map(|span| stored.slice(span))))
    }
}

impl<'s, 'arena, 'region: 'arena, const W: usize, const ID: u8, K: Shape<W>>
    TryFrom<Reply<'s, 'arena, 'region, ID>> for Groups<'s, 'arena, 'region, W, K>
{
    type Error = Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match frame::raw::aggregate(wire) {
            Aggregate::Array(array) => array,
            Aggregate::Nil(nil) => {
                return Ok(Self {
                    batch: nil.retained(),
                    cursor: storage::Cursor::empty(),
                });
            }
            Aggregate::Other(wire) => return Err(reply::raw::actual(wire, Expectation::Array)),
        };
        let stored = array.get();
        let actual = stored.len();
        if !actual.is_multiple_of(W) {
            let (Array { frame, nodes, .. }, keep) = array.into_parts();
            drop(nodes);
            drop(frame);
            drop(keep);
            return Err(Decode::ArrayMultiple { width: W, actual }.into());
        }
        let start = storage::Array {
            next: stored.nodes.cursor().next,
            len: stored.len,
        };
        match Self::read(stored, start) {
            Ok(cursor) => Ok(Self {
                batch: array.retained(),
                cursor,
            }),
            Err(fault) => Err(array.reject(fault)),
        }
    }
}

impl<const W: usize, K> Groups<'_, '_, '_, W, K> {
    pub(super) fn read(
        stored: &Array<'_, '_>,
        start: storage::Array,
    ) -> Result<storage::Cursor<K>, Fault>
    where
        K: Shape<W>,
    {
        const { assert!(W != 0 && W <= u32::MAX as usize) };
        let left = (start.len as usize / W) as u32;
        let mut cursor: storage::Cursor = storage::Cursor {
            next: start.next,
            remaining: if K::SCORED { left } else { start.len },
            state: marker::PhantomData,
        };
        while let Some(next) = cursor.pop() {
            let node = stored.nodes.read(*next);
            match node.kind() {
                parser::Kind::Bulk(_) => {}
                parser::Kind::Nil if K::NIL => {}
                value => return Err(Fault::expected(K::EXPECTED, value)),
            }
            *next = if K::SCORED {
                stored.number_next(node.next())?
            } else {
                node.next()
            };
        }
        Ok(storage::Cursor {
            next: start.next,
            remaining: left,
            state: marker::PhantomData,
        })
    }
}
