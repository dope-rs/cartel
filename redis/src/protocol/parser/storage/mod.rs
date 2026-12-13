use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};
use o3::{
    alloc,
    depot::{Bounds, queue::indexed::fifo},
};
use std::{cell, iter, num};

use crate::{
    client::GeoCoord,
    protocol::parser::{self, Cursor, Node, Tape, capacity, storage::sealed::Tag},
};

pub(super) mod sealed;

/// Fixed parser storage borrowed by one Redis port.
#[derive(Default)]
pub struct Storage<'d> {
    pub(in crate::protocol::parser) tapes: fifo::raw::Pool<Tag, u64>,
    remaining: cell::Cell<usize>,
    waiters: fifo::raw::Store<ready::Target<'d>, (), 1, ()>,
}

pub(super) enum Error {
    Blocked,
    Full,
}

#[derive(Clone, Copy)]
pub enum Coordinate {}

pub(crate) struct Region<'s> {
    pub(in crate::protocol::parser) nodes: Option<Tape<'s>>,
    pub(in crate::protocol::parser) len: u32,
}

impl<'s> Region<'s> {
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    pub(crate) fn iter(&self) -> Iter<'_, 's> {
        let Some(nodes) = &self.nodes else {
            return Iter(None);
        };
        Iter::borrowed(nodes.cursor().with_state(self.len))
    }
}

/// An array length that does not satisfy the requested width.
#[derive(Clone, Debug)]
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
            tapes: fifo::raw::Pool::try_new(nodes as u32, (Tag::Nil, parser::Span::NIL))?,
            remaining: cell::Cell::new(capacity.lanes()),
            waiters: fifo::raw::Store::try_new(conns)?,
        })
    }

    pub(crate) const NODE_SIZE: usize = fifo::raw::Pool::<Tag, u64>::ROW_SIZE;
}

pub struct Iter<'a, 's, P = ()>(Option<Cursor<'a, 's, P>>);

impl<P> Clone for Iter<'_, '_, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P> Copy for Iter<'_, '_, P> {}

impl<'a, 's, P> Iter<'a, 's, P> {
    pub(in crate::protocol::parser) fn borrowed(cursor: Cursor<'a, 's, P>) -> Self {
        Self(Some(cursor))
    }
}

impl<P> Iterator for Iter<'_, '_, P> {
    type Item = Option<GeoCoord>;

    fn next(&mut self) -> Option<Self::Item> {
        let cursor = self.0.as_mut()?;
        let left = num::NonZero::new(cursor.state)?;
        cursor.state = left.get() - 1;
        if matches!(cursor.next()?.0, Tag::Nil) {
            return Some(None);
        }
        Some(Some(GeoCoord::new(
            f64::from_bits(cursor.next()?.1),
            f64::from_bits(cursor.next()?.1),
        )))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = match &self.0 {
            Some(cursor) => cursor.state as usize,
            None => 0,
        };
        (len, Some(len))
    }
}

impl<P> ExactSizeIterator for Iter<'_, '_, P> {}
impl<P> iter::FusedIterator for Iter<'_, '_, P> {}

/// An in-progress tape whose nodes are already in their final retained storage.
/// A session keeps its waiter slot until admission or teardown.
pub(crate) struct Builder<'a, 'd> {
    pub(in crate::protocol::parser) storage: &'a Storage<'d>,
    waiting: Option<fifo::raw::Entry<'a, ready::Target<'d>, (), 1, ()>>,
    pub(in crate::protocol::parser) ends: Tape<'a>,
    pub(in crate::protocol::parser) root: Option<Node>,
    pub(in crate::protocol::parser) retained: parser::Span,
}

impl<'d> Storage<'d> {
    pub(in crate::protocol::parser) fn builder(&self) -> Builder<'_, 'd> {
        Builder {
            storage: self,
            waiting: None,
            ends: self.tapes.chain(),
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

    pub(in crate::protocol::parser) fn try_append(&mut self, value: Node) -> Result<(), Error> {
        if self.ends.try_push(value.tag(), value.payload()).is_err() {
            return Err(Error::Full);
        }
        Ok(())
    }

    pub(in crate::protocol::parser) fn reset(&mut self) {
        *self = self.storage.builder();
    }

    pub(super) fn wait<const ID: u8>(
        &mut self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        target: ready::Target<'d>,
    ) -> Result<(), Bounds> {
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
