use dope::core::driver::schedule::ready;
use o3::{alloc, depot::queue::indexed::fifo::store};
use std::{cell, iter, marker, mem};

use crate::{client::GeoCoord, protocol::parser};

mod cursors;
mod gate;
pub(in crate::protocol::parser) use cursors::{Array, Cursor};
pub(crate) use gate::Builder;
pub(in crate::protocol::parser) use gate::Phase;
mod tape;
#[doc(hidden)]
pub use tape::Tape;

/// Fixed parser storage borrowed by one Redis port.
#[derive(Default)]
pub struct Storage<'d> {
    pub(in crate::protocol::parser) tapes: parser::Pool,
    remaining: cell::Cell<usize>,
    waiters: store::Store<ready::Target<'d>, cell::Cell<Option<ready::Target<'d>>>, 1, ()>,
}

pub(super) enum Error {
    Blocked,
    Full,
}

#[derive(Clone, Copy)]
pub(crate) enum Raw {}

#[derive(Clone, Copy)]
pub(crate) enum Coordinate {}

pub(crate) struct Region<'a, K> {
    tape: Tape<'a>,
    start: Cursor<K>,
}

/// An array length that does not satisfy the requested width.
#[derive(Debug)]
pub struct Length {
    pub width: usize,
    pub actual: usize,
}

impl<'d> Storage<'d> {
    pub(crate) fn try_new(capacity: parser::capacity::Capacity) -> Result<Self, alloc::Error> {
        let nodes = capacity.get();
        let conns = if nodes == 0 {
            0
        } else {
            capacity.connections()
        };
        Ok(Self {
            tapes: parser::Pool::try_new(nodes)?,
            remaining: cell::Cell::new(capacity.lanes()),
            waiters: store::Store::try_new(conns)?,
        })
    }

    pub(crate) const NODE_SIZE: usize = mem::size_of::<cell::Cell<parser::Node>>();
}

impl<K> Region<'_, K> {
    pub(crate) fn len(&self) -> usize {
        self.start.remaining() as usize
    }

    pub(in crate::protocol::parser) fn cursor(&self) -> Cursor<K> {
        Cursor {
            next: self.start.next,
            remaining: self.start.remaining,
            state: marker::PhantomData,
        }
    }
}

pub struct CoordinateIter<'a, 's> {
    source: &'a Region<'s, Coordinate>,
    cursor: Cursor<Coordinate>,
}

impl<'a, 's> CoordinateIter<'a, 's> {
    pub(crate) fn new(source: &'a Region<'s, Coordinate>) -> Self {
        Self {
            source,
            cursor: source.cursor(),
        }
    }
}

impl Iterator for CoordinateIter<'_, '_> {
    type Item = Option<GeoCoord>;

    /// Reads only validated shapes and float payloads.
    fn next(&mut self) -> Option<Self::Item> {
        let cursor = self.cursor.pop()?;
        let member = self.source.tape.read(*cursor);
        let (value, next) = if matches!(member.meta.tag, parser::Tag::Nil) {
            (None, member.next())
        } else {
            let lon = self.source.tape.read(member.next());
            let lat = self.source.tape.read(lon.next());
            (
                Some([f64::from_bits(lon.payload), f64::from_bits(lat.payload)]),
                lat.next(),
            )
        };
        *cursor = next;
        Some(value.map(|[lng, lat]| GeoCoord::new(lng, lat)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.cursor.remaining() as usize;
        (len, Some(len))
    }
}

impl ExactSizeIterator for CoordinateIter<'_, '_> {}
impl iter::FusedIterator for CoordinateIter<'_, '_> {}

const _: [(); 4] = [(); mem::size_of::<Option<parser::Key<parser::Occupied>>>()];
const _: [(); 16] = [(); mem::size_of::<cell::Cell<parser::Node>>()];
