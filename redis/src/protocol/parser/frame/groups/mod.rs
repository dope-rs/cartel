use crate::{
    protocol::parser::{
        self,
        frame::{Array, Bulk, Exact, Iter, Maybe, Reply, Row, Scored, Stored},
        storage,
    },
    value::{self, reply},
};
use cartel_core::reply::{retain, usage};
use o3::mem::{Rejected, slot};
use std::{
    marker,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr, str,
};

pub(in crate::protocol::parser::frame) mod fault;
mod shape;

use fault::Fault;
use shape::Shape;

pub(super) struct Batch<'s, 'arena, 'region> {
    node: retain::raw::Node<
        'arena,
        'region,
        Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
    pub(super) array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
}

impl<'s, 'arena, 'region> Batch<'s, 'arena, 'region> {
    pub(super) unsafe fn into_parts(self) -> (Array<'s, 'region>, retain::Held<'arena, 'region>) {
        // SAFETY: a positive selection holds the sole live Array field, with all its loans ended.
        let array = unsafe { self.array.assume_init().as_ptr().read() };
        let keep = unsafe { self.node.recycle() };
        (array, keep)
    }
}

/// A retained child array carrying its validated row form.
pub struct Groups<'s, 'arena, 'region, const W: usize, K = Bulk<W>> {
    pub(super) batch: Batch<'s, 'arena, 'region>,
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
            source: &self.batch.array,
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
        Row::next(slot::raw::Vacant::new(place).insert(self), cursor)
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'s, 'arena, 'region, N>, Rejected<Self, storage::Length>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.len();
        if actual != N {
            return Err(Rejected::new(self, storage::Length { width: N, actual }));
        }
        // SAFETY: N is positive and equals the validated remaining bulk count.
        let first = unsafe { self.cursor.next.assume_init() };
        Ok(Exact {
            first,
            batch: self.batch,
        })
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1, Maybe> {
    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], reply::Decode<value::Bytes<'arena, 'region>>> {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        let actual = self.len();
        if actual != N {
            return Err(reply::Decode::ArrayLength {
                expected: N,
                actual,
            });
        }
        // SAFETY: the positive exact length keeps the original first key initialized.
        let mut next = unsafe { self.cursor.next.assume_init() };
        let stored = unsafe { self.batch.array.assume_init().as_ref() };
        let spans = stored.nodes.optionals::<N>(&mut next);
        Ok(spans.map(|span| span.map(|span| stored.slice(span))))
    }
}

impl<'s, 'arena, 'region: 'arena, const W: usize, const ID: u8, K: Shape<W>>
    TryFrom<Reply<'s, 'arena, 'region, ID>> for Groups<'s, 'arena, 'region, W, K>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (array, start) = match wire.0.get() {
            value::Event::Array(array) => (
                MaybeUninit::new(ptr::NonNull::from(array)),
                storage::Array {
                    next: array.nodes.cursor().next,
                    len: array.len,
                },
            ),
            value::Event::Nil => (
                MaybeUninit::uninit(),
                storage::Array {
                    next: MaybeUninit::uninit(),
                    len: 0,
                },
            ),
            _ => {
                return Err(wire.actual(reply::Expectation::Array));
            }
        };
        Self::read(wire, array, start)
    }
}

impl<'s, 'arena, 'region: 'arena, const W: usize, K> Groups<'s, 'arena, 'region, W, K> {
    pub(in crate::protocol::parser::frame) fn read<const ID: u8>(
        wire: Reply<'s, 'arena, 'region, ID>,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        start: storage::Array,
    ) -> Result<
        Groups<'s, 'arena, 'region, W, K>,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    >
    where
        K: Shape<W>,
    {
        const { assert!(W != 0 && W <= u32::MAX as usize) };
        let actual = start.len as usize;
        if !actual.is_multiple_of(W) {
            // SAFETY: a nonmultiple width has positive length and a live Array.
            let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
            let keep = unsafe { wire.0.recycle() };
            drop(nodes);
            drop(frame);
            drop(keep);
            return Err(reply::Decode::ArrayMultiple { width: W, actual }.into());
        }
        let left = (actual / W) as u32;
        let mut cursor: storage::Cursor = storage::Cursor {
            next: start.next,
            remaining: if K::SCORED { left } else { start.len },
            state: marker::PhantomData,
        };
        while let Some(next) = cursor.pop() {
            // SAFETY: this positive cursor and address belong to the same live Array.
            let stored = unsafe { array.assume_init().as_ref() };
            let node = stored.nodes.read(*next);
            let value = node.kind();
            match value {
                parser::Kind::Bulk(_) => {}
                parser::Kind::Nil if K::NIL => {}
                _ => return Err(wire.reject(array, Fault::expected(K::EXPECTED, value))),
            }
            *next = if K::SCORED {
                match stored.number_next(node.next()) {
                    Ok(next) => next,
                    Err(error) => return Err(wire.reject(array, error)),
                }
            } else {
                node.next()
            };
        }
        Ok(Groups {
            batch: Batch {
                node: wire.0,
                array,
            },
            cursor: storage::Cursor {
                next: start.next,
                remaining: left,
                state: marker::PhantomData,
            },
        })
    }
}
