use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};
use o3::{
    alloc,
    depot::queue::indexed::{fifo::store, shared},
};
use std::{cell, iter, mem, num};

use crate::{
    client::GeoCoord,
    protocol::parser::{self, Cursor, Node, Tape, capacity, storage::sealed::Tag},
};

pub(super) mod sealed;

/// Fixed parser storage borrowed by one Redis port.
#[derive(Default)]
pub struct Storage<'d> {
    pub(in crate::protocol::parser) tapes: parser::Pool,
    remaining: cell::Cell<usize>,
    waiters: store::Store<ready::Target<'d>, (), 1, ()>,
}

pub(super) enum Error {
    Blocked,
    Full,
}

#[derive(Clone, Copy)]
pub enum Coordinate {}

pub(crate) struct Region<'s> {
    pub(in crate::protocol::parser) nodes: Tape<'s>,
    pub(in crate::protocol::parser) cursor: Cursor<Coordinate>,
}

impl<'s> Region<'s> {
    pub(crate) fn len(&self) -> usize {
        self.cursor.remaining as usize
    }

    pub(crate) fn iter(&self) -> Iter<'_, 's> {
        Iter::borrowed(&self.nodes, self.cursor)
    }
}

/// An array length that does not satisfy the requested width.
#[derive(Debug)]
pub struct Length {
    pub width: usize,
    pub actual: usize,
}

impl Storage<'_> {
    pub(crate) fn try_new(capacity: capacity::Capacity) -> Result<Self, alloc::Error> {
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

#[derive(Clone, Copy)]
pub struct Iter<'a, 's> {
    source: &'a Tape<'s>,
    cursor: Cursor<Coordinate>,
}

impl<'a, 's> Iter<'a, 's> {
    pub(in crate::protocol::parser) fn borrowed(
        source: &'a Tape<'s>,
        cursor: Cursor<Coordinate>,
    ) -> Self {
        Self { source, cursor }
    }
}

impl Iterator for Iter<'_, '_> {
    type Item = Option<GeoCoord>;

    /// Reads only validated shapes and float payloads.
    fn next(&mut self) -> Option<Self::Item> {
        let cursor = self.cursor.pop()?;
        if matches!(self.source.advance(cursor).tag(), sealed::Tag::Nil) {
            return Some(None);
        }
        Some(Some(GeoCoord::new(
            f64::from_bits(self.source.advance(cursor).payload()),
            f64::from_bits(self.source.advance(cursor).payload()),
        )))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.cursor.size_hint()
    }
}

impl ExactSizeIterator for Iter<'_, '_> {}
impl iter::FusedIterator for Iter<'_, '_> {}

/// An in-progress tape whose nodes are already in their final retained storage.
/// A session keeps its waiter slot until admission or teardown.
pub(crate) struct Builder<'a, 'd> {
    pub(in crate::protocol::parser) storage: &'a Storage<'d>,
    waiting: Option<store::Entry<'a, ready::Target<'d>, (), 1, ()>>,
    pub(in crate::protocol::parser) ends: Option<parser::Ends>,
    pub(in crate::protocol::parser) root: Option<Node<()>>,
    pub(in crate::protocol::parser) retained: parser::Span,
}

impl<'d> Storage<'d> {
    pub(in crate::protocol::parser) fn builder(&self) -> Builder<'_, 'd> {
        Builder {
            storage: self,
            waiting: None,
            ends: None,
            root: None,
            retained: parser::Span(0),
        }
    }
}

impl<'d> Builder<'_, 'd> {
    pub(in crate::protocol::parser) fn try_root<const RESUME: bool>(
        &mut self,
        tag: Tag,
        len: num::NonZero<u32>,
    ) -> Result<(), Error> {
        if RESUME && let Some(waiting) = &self.waiting {
            if waiting.is_linked::<0>() {
                return Err(Error::Blocked);
            }
            self.waiting = None;
        } else {
            let left = self.storage.remaining.get();
            if left == 0 {
                return Err(Error::Blocked);
            }
            self.storage.remaining.set(left - 1);
        }
        self.root = Some(Node::group(tag, len.get()));
        Ok(())
    }

    pub(in crate::protocol::parser) fn try_append(
        &mut self,
        value: parser::Node<()>,
    ) -> Result<(), Error> {
        self.storage.tapes.append(&mut self.ends, value)
    }

    pub(in crate::protocol::parser) fn reset(&mut self) {
        *self = self.storage.builder();
    }

    pub(super) fn wait<const ID: u8>(
        &mut self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        target: ready::Target<'d>,
    ) -> Result<(), shared::Bounds> {
        if self.waiting.is_none() {
            let slot = self.storage.waiters.try_entry(conn.index().into_usize())?;
            slot.push::<0>(target);
            self.waiting = Some(slot);
        }
        Ok(())
    }
}

impl Drop for Builder<'_, '_> {
    fn drop(&mut self) {
        self.storage.tapes.release(self.ends.as_ref());
        if let Some(waiting) = &self.waiting {
            if waiting.is_linked::<0>() {
                waiting.clear::<0>();
                return;
            }
        } else if self.root.is_none() {
            return;
        }
        self.storage.release();
    }
}

impl Storage<'_> {
    pub(in crate::protocol::parser) fn release(&self) {
        let Some((_, target)) = self.waiters.queue::<0>().next() else {
            self.remaining.set(self.remaining.get().wrapping_add(1));
            return;
        };
        target.wake();
    }
}
