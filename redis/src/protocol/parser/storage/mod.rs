use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};
use o3::{
    alloc,
    depot::queue::indexed::{fifo::store, shared},
};
use std::{cell, iter, marker, mem, num, task::Poll};

use crate::{
    client::GeoCoord,
    protocol::parser::{self, capacity},
};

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

pub struct Iter<'a, 's> {
    source: &'a Region<'s, Coordinate>,
    cursor: Cursor<Coordinate>,
}

impl<'a, 's> Iter<'a, 's> {
    pub(crate) fn new(source: &'a Region<'s, Coordinate>) -> Self {
        Self {
            source,
            cursor: source.cursor(),
        }
    }
}

impl Iterator for Iter<'_, '_> {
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

impl ExactSizeIterator for Iter<'_, '_> {}
impl iter::FusedIterator for Iter<'_, '_> {}

const _: [(); 4] = [(); mem::size_of::<Option<parser::Key<parser::Occupied>>>()];
const _: [(); 16] = [(); mem::size_of::<cell::Cell<parser::Node>>()];

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) struct Cursor<K = Raw> {
    pub(in crate::protocol::parser) next: mem::MaybeUninit<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) remaining: u32,
    pub(in crate::protocol::parser) state: marker::PhantomData<K>,
}

pub(in crate::protocol::parser) struct Array {
    pub(in crate::protocol::parser) next: mem::MaybeUninit<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) len: u32,
}

impl<K> Cursor<K> {
    pub(in crate::protocol::parser) fn pop(
        &mut self,
    ) -> Option<&mut parser::Key<parser::Occupied>> {
        let left = num::NonZero::new(self.remaining)?;
        self.remaining = left.get() - 1;
        // SAFETY: positive remaining is created only with a real key from this
        // owner's validated child chain. Empty cursors have remaining zero.
        Some(unsafe { self.next.assume_init_mut() })
    }

    pub(in crate::protocol::parser) fn empty() -> Self {
        Self {
            next: mem::MaybeUninit::uninit(),
            remaining: 0,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn new(next: parser::Key<parser::Occupied>, left: u32) -> Self {
        Self {
            next: mem::MaybeUninit::new(next),
            remaining: left,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn remaining(&self) -> u32 {
        self.remaining
    }
}

const _: [(); 8] = [(); mem::size_of::<Cursor>()];

pub(in crate::protocol::parser) struct Waiting<'a, 'd> {
    slot: store::Entry<'a, ready::Target<'d>, cell::Cell<Option<ready::Target<'d>>>, 1, ()>,
    target: ready::Target<'d>,
}

pub(in crate::protocol::parser) enum Phase<'a, 'd> {
    Idle,
    Held,
    Waiting(Waiting<'a, 'd>),
}

/// An in-progress tape whose nodes are already in their final retained storage.
pub(crate) struct Builder<'a, 'd> {
    pub(in crate::protocol::parser) storage: &'a Storage<'d>,
    pub(in crate::protocol::parser) phase: Phase<'a, 'd>,
    pub(in crate::protocol::parser) tail: Option<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) len: u32,
    pub(in crate::protocol::parser) declared: u32,
    pub(in crate::protocol::parser) retained: u32,
}

impl<'d> Storage<'d> {
    pub(in crate::protocol::parser) fn builder(&self) -> Builder<'_, 'd> {
        Builder {
            storage: self,
            phase: Phase::Idle,
            tail: None,
            len: 0,
            declared: 0,
            retained: 0,
        }
    }
}

impl<'a, 'd> Builder<'a, 'd> {
    pub(in crate::protocol::parser) fn try_push(
        &mut self,
        slot: num::NonZero<u32>,
        value: parser::Kind,
    ) -> Result<(), Error> {
        let storage = self.storage;
        match self.tail {
            Some(tail) => {
                let Some(tail) = storage.tapes.append(tail, &value, &mut self.retained) else {
                    return Err(Error::Full);
                };
                self.tail = Some(tail);
            }
            None if self.len == 0 => match value {
                parser::Kind::Array(len) if len != 0 => {
                    if self.acquire().is_pending() {
                        return Err(Error::Blocked);
                    }
                    self.declared = len;
                }
                _ => return Ok(()),
            },
            None => {
                let Some(tail) = storage.tapes.first(&value, &mut self.retained) else {
                    return Err(Error::Full);
                };
                self.tail = Some(tail);
            }
        }
        self.len = slot.get();
        Ok(())
    }

    pub(in crate::protocol::parser) fn reset(&mut self) {
        *self = self.storage.builder();
    }

    fn acquire(&mut self) -> Poll<()> {
        match &self.phase {
            Phase::Idle => {
                let gate = self.storage;
                let left = gate.remaining.get();
                if left == 0 {
                    return Poll::Pending;
                }
                gate.remaining.set(left - 1);
            }
            Phase::Waiting(waiting) if self.storage.resume(waiting).is_pending() => {
                return Poll::Pending;
            }
            Phase::Waiting(_) => {}
            Phase::Held => return Poll::Ready(()),
        }
        self.phase = Phase::Held;
        Poll::Ready(())
    }

    pub(crate) fn wait<const ID: u8>(
        &mut self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        target: ready::Target<'d>,
    ) -> Result<(), shared::Bounds> {
        let index = conn.index().into_usize();
        match &self.phase {
            Phase::Held => return Ok(()),
            Phase::Waiting(waiting)
                if waiting.slot.index() == index && waiting.target == target =>
            {
                return Ok(());
            }
            Phase::Idle | Phase::Waiting(_) => {}
        }
        let slot = self.storage.waiters.try_entry(index)?;
        if slot.get::<0>() != Some(target) {
            slot.push::<0>(target);
        }
        let next = Waiting { slot, target };
        if let Phase::Waiting(waiting) = mem::replace(&mut self.phase, Phase::Waiting(next)) {
            self.storage.cancel(waiting);
        }
        Ok(())
    }
}

impl Drop for Builder<'_, '_> {
    fn drop(&mut self) {
        self.storage.tapes.release(self.tail);
        let phase = mem::replace(&mut self.phase, Phase::Idle);
        match phase {
            Phase::Idle => {}
            Phase::Held => self.storage.release(),
            Phase::Waiting(waiting) => self.storage.cancel(waiting),
        }
    }
}

impl<'d> Storage<'d> {
    fn resume(&self, waiting: &Waiting<'_, 'd>) -> Poll<()> {
        let granted = waiting.slot.state();
        if granted.get() == Some(waiting.target) {
            granted.set(None);
            return Poll::Ready(());
        }
        let left = self.remaining.get();
        if left == 0 {
            return Poll::Pending;
        }
        if waiting.slot.get::<0>() == Some(waiting.target) {
            waiting.slot.clear::<0>();
        }
        self.remaining.set(left - 1);
        Poll::Ready(())
    }

    fn cancel(&self, waiting: Waiting<'_, 'd>) {
        if waiting.slot.get::<0>() == Some(waiting.target) {
            waiting.slot.clear::<0>();
        }
        let granted = waiting.slot.state();
        if granted.get() == Some(waiting.target) {
            granted.set(None);
            self.release();
        }
    }
}

impl Storage<'_> {
    pub(in crate::protocol::parser) fn release(&self) {
        let Some((slot, target)) = self.waiters.queue::<0>().next() else {
            self.remaining.set(self.remaining.get().wrapping_add(1));
            return;
        };
        slot.state().set(Some(target));
        target.wake();
    }
}
