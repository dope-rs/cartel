use o3::{alloc, mem::Rejected};
use std::{cell, iter, marker, mem};

use crate::{client::GeoCoord, protocol::parser};
use parser::{capacity, limit};

mod cursors;
mod gate;
pub(in crate::protocol::parser) use cursors::{Array, Batch, Cursor, Read};
pub(crate) use gate::Builder;
pub(super) use gate::Stored;
mod tape;
#[doc(hidden)]
pub use gate::Lane;
#[doc(hidden)]
pub use tape::Tape;

/// Fixed parser storage owned by the Redis port for its complete driver lifetime.
///
pub struct Storage<'d> {
    tapes: parser::Pool,
    gate: gate::Gate<'d>,
}

pub(super) struct Finished<'a, 'g> {
    pub(super) nodes: Tape<'a>,
    pub(super) lane: Lane<'a, 'g>,
}

pub(super) enum Error {
    Blocked(limit::Slot),
    Full(limit::Slot),
}

#[derive(Clone, Copy)]
pub(crate) enum Raw {}

#[derive(Clone, Copy)]
pub(crate) enum Maybe {}

#[derive(Clone, Copy)]
pub(crate) enum Scored {}

#[derive(Clone, Copy)]
pub(crate) enum Coordinate {}

#[derive(Clone, Copy)]
pub(crate) enum Bulk<const W: usize> {}

pub(crate) struct Region<'a, K> {
    tape: Tape<'a>,
    start: Cursor<K>,
    len: u32,
}

/// The exact bulk batch proven on this retained tape.
pub(crate) struct Exact<'a, const N: usize> {
    tape: Tape<'a>,
    batch: Batch<N, Bulk<1>>,
}

pub(in crate::protocol::parser) trait Flat<'a> {
    fn into_bulks(self) -> Region<'a, Bulk<1>>;
}

/// An array length that does not satisfy the requested width.
#[derive(Debug)]
pub struct Length {
    pub width: usize,
    pub actual: usize,
}

pub(crate) enum Mismatch<S = parser::Span> {
    Server(S),
    Value(parser::Value<S>),
}

impl<'d> Storage<'d> {
    #[doc(hidden)]
    pub fn try_new(capacity: capacity::Capacity) -> Result<Self, alloc::Error> {
        let conns = capacity.connections();
        Ok(Self {
            tapes: parser::Pool::try_new(capacity.get())?,
            gate: gate::Gate::try_new(conns, capacity.lanes())?,
        })
    }

    pub(crate) const NODE_SIZE: usize = mem::size_of::<cell::Cell<parser::Node>>();
}

impl<K> Region<'_, K> {
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    pub(in crate::protocol::parser) fn cursor(&self) -> Cursor<K> {
        Cursor {
            next: self.start.next,
            remaining: self.start.remaining,
            state: marker::PhantomData,
        }
    }
}

impl<'a> Region<'a, Bulk<1>> {
    pub(in crate::protocol::parser) fn try_chunks<const N: usize>(
        self,
    ) -> Result<Region<'a, Bulk<N>>, Rejected<Self, Length>> {
        let () = Batch::<N>::VALID;
        let actual = self.len as usize;
        if !actual.is_multiple_of(N) {
            return Err(Rejected::new(self, Length { width: N, actual }));
        }
        Ok(Region {
            tape: self.tape,
            start: self.start.cast(),
            len: (actual / N) as u32,
        })
    }

    pub(in crate::protocol::parser) fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'a, N>, Rejected<Self, Length>> {
        match self.start.batch_exact() {
            Ok(batch) => Ok(Exact {
                tape: self.tape,
                batch,
            }),
            Err(actual) => Err(Rejected::new(self, Length { width: N, actual })),
        }
    }
}

impl<const W: usize> Region<'_, Bulk<W>> {
    pub(in crate::protocol::parser) fn bulks<const N: usize>(
        &self,
        batch: Batch<N, Bulk<W>>,
    ) -> Read<[parser::Span; N], Bulk<W>> {
        self.tape.bulks(batch)
    }
}

impl<'a, const W: usize> Flat<'a> for Region<'a, Bulk<W>> {
    fn into_bulks(self) -> Region<'a, Bulk<1>> {
        Region {
            tape: self.tape,
            len: self.start.remaining(),
            start: self.start.cast(),
        }
    }
}

impl<'a, const N: usize> Exact<'a, N> {
    pub(in crate::protocol::parser) fn bulks(&self) -> [parser::Span; N] {
        self.tape.bulks(self.batch).value
    }
}

impl<'a, const N: usize> Flat<'a> for Exact<'a, N> {
    fn into_bulks(self) -> Region<'a, Bulk<1>> {
        Region {
            tape: self.tape,
            start: Cursor {
                next: self.batch.next,
                remaining: N as u32,
                state: marker::PhantomData,
            },
            len: N as u32,
        }
    }
}

impl Region<'_, Maybe> {
    pub(in crate::protocol::parser) fn optionals<const N: usize>(
        &self,
        batch: Batch<N, Maybe>,
    ) -> Read<[Option<parser::Span>; N], Maybe> {
        let mut next = batch.next;
        let value = [(); N].map(|()| {
            let node = self.tape.pool.read(next);
            next = node.next();
            node.maybe_span()
        });
        Read {
            value,
            cursor: batch.finish(next),
        }
    }
}

impl Region<'_, Scored> {
    pub(in crate::protocol::parser) fn scored(
        &self,
        batch: Batch<2, Scored>,
    ) -> Read<(parser::Span, f64), Scored> {
        let member = self.tape.pool.read(batch.next);
        let score = self.tape.pool.read(member.next());
        Read {
            value: (
                parser::Span::from_stored(member.payload),
                f64::from_bits(score.payload),
            ),
            cursor: batch.finish(score.next()),
        }
    }
}

pub struct CoordinateIter<'a, 's, 'arena, 'region> {
    source: &'a Region<'s, Coordinate>,
    cursor: Cursor<Coordinate>,
    credit: marker::PhantomData<(&'arena (), &'region ())>,
}

impl<'a, 's> CoordinateIter<'a, 's, '_, '_> {
    pub(crate) fn new(source: &'a Region<'s, Coordinate>) -> Self {
        Self {
            source,
            cursor: source.cursor(),
            credit: marker::PhantomData,
        }
    }
}

impl Iterator for CoordinateIter<'_, '_, '_, '_> {
    type Item = Option<GeoCoord>;

    /// Reads only validated shapes and float payloads.
    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.cursor.batch::<1>()?;
        let member = self.source.tape.pool.read(batch.next);
        let (value, next) = if matches!(member.meta.tag, parser::Tag::Nil) {
            (None, member.next())
        } else {
            let lon = self.source.tape.pool.read(member.next());
            let lat = self.source.tape.pool.read(lon.next());
            (
                Some([f64::from_bits(lon.payload), f64::from_bits(lat.payload)]),
                lat.next(),
            )
        };
        self.cursor = batch.finish(next);
        Some(value.map(|[lng, lat]| GeoCoord::new(lng, lat)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.cursor.remaining() as usize;
        (len, Some(len))
    }
}

impl ExactSizeIterator for CoordinateIter<'_, '_, '_, '_> {}
impl iter::FusedIterator for CoordinateIter<'_, '_, '_, '_> {}

const _: [(); 32] = [(); mem::size_of::<Region<'_, Raw>>()];
const _: [(); 24] = [(); mem::size_of::<Exact<'_, 1>>()];
const _: [(); 24] = [(); mem::size_of::<Option<Exact<'_, 1>>>()];
const _: [(); 4] = [(); mem::size_of::<Option<parser::Key<parser::Occupied>>>()];
const _: [(); 56] = [(); mem::size_of::<Builder<'_, '_>>()];
const _: [(); 16] = [(); mem::size_of::<Stored<'_, '_, '_>>()];
const _: [(); 16] = [(); mem::size_of::<Result<Stored<'_, '_, '_>, Error>>()];
const _: [(); 16] = [(); mem::size_of::<cell::Cell<parser::Node>>()];
