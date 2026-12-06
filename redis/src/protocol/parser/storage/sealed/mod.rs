use crate::protocol::parser::{self, Kind, Span};
use o3::alloc::{self, BoxSliceExt};
use std::{cell, marker, mem, num};

pub(in crate::protocol::parser) mod tape;
use tape::Tape;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::protocol::parser) struct Key<S> {
    raw: num::NonZero<u32>,
    state: marker::PhantomData<S>,
}

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) enum Vacant {}

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) enum Occupied {}

impl<S> Key<S> {
    fn new(offset: u32) -> Self {
        let raw = num::NonZero::<u32>::MIN.saturating_add(offset);
        Self {
            raw,
            state: marker::PhantomData,
        }
    }

    const fn raw(self) -> num::NonZero<u32> {
        self.raw
    }

    fn offset(self) -> usize {
        self.raw.get() as usize - 1
    }
}

impl Key<Vacant> {
    const fn occupy(self) -> Key<Occupied> {
        Key {
            raw: self.raw,
            state: marker::PhantomData,
        }
    }
}

impl Key<Occupied> {
    const fn vacate(self) -> Key<Vacant> {
        Key {
            raw: self.raw,
            state: marker::PhantomData,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::protocol::parser) enum Tag {
    Nil,
    Ok,
    Status,
    Error,
    Integer,
    Bulk,
    Array,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::protocol::parser) struct Node<L = num::NonZero<u32>> {
    next: L,
    tag: Tag,
    payload: u64,
}

impl From<Kind> for Node<()> {
    fn from(value: Kind) -> Self {
        let (tag, payload) = match value {
            Kind::Nil => (Tag::Nil, 0),
            Kind::Ok => (Tag::Ok, 0),
            Kind::Status(span) => (Tag::Status, span.0),
            Kind::Error(span) => (Tag::Error, span.0),
            Kind::Integer(value) => (Tag::Integer, value as u64),
            Kind::Bulk(span) => (Tag::Bulk, span.0),
            Kind::Array(len) => (Tag::Array, u64::from(len)),
        };
        Self {
            next: (),
            tag,
            payload,
        }
    }
}

impl Node<()> {
    pub(in crate::protocol::parser) fn parts(self) -> (Tag, i64) {
        (self.tag, self.payload as i64)
    }

    pub(in crate::protocol::parser) fn retained(self, extent: u32) -> Span {
        match self.tag {
            Tag::Status | Tag::Error | Tag::Bulk => Span(self.payload),
            _ => Span(u64::from(extent) << 32),
        }
    }

    pub(in crate::protocol::parser) fn children(self) -> Option<num::NonZero<u32>> {
        match self.tag {
            Tag::Array => num::NonZero::new(self.payload as u32),
            _ => None,
        }
    }

    fn link(self, next: Key<Occupied>, retained: &mut u32) -> Node {
        if matches!(self.tag, Tag::Status | Tag::Error | Tag::Bulk) {
            *retained = (*retained).max(Span(self.payload).parts().1);
        }
        Node {
            next: next.raw(),
            tag: self.tag,
            payload: self.payload,
        }
    }
}

impl Node {
    const fn vacant(next: Key<Vacant>) -> Self {
        Self {
            next: next.raw(),
            tag: Tag::Nil,
            payload: 0,
        }
    }

    pub(in crate::protocol::parser) const fn next(self) -> Key<Occupied> {
        Key {
            raw: self.next,
            state: marker::PhantomData,
        }
    }

    const fn vacant_next(self) -> Key<Vacant> {
        Key {
            raw: self.next,
            state: marker::PhantomData,
        }
    }

    const fn with_next(mut self, next: Key<Occupied>) -> Self {
        self.next = next.raw();
        self
    }

    const fn with_free(mut self, next: Key<Vacant>) -> Self {
        self.next = next.raw();
        self
    }

    pub(in crate::protocol::parser) fn with_float(mut self, value: f64) -> Self {
        self.payload = value.to_bits();
        self
    }

    pub(in crate::protocol::parser) const fn payload(self) -> u64 {
        self.payload
    }

    pub(in crate::protocol::parser) const fn is_nil(self) -> bool {
        matches!(self.tag, Tag::Nil)
    }

    pub(in crate::protocol::parser) fn kind(self) -> Kind {
        match self.tag {
            Tag::Nil => Kind::Nil,
            Tag::Ok => Kind::Ok,
            Tag::Status => Kind::Status(Span(self.payload)),
            Tag::Error => Kind::Error(Span(self.payload)),
            Tag::Integer => Kind::Integer(self.payload as i64),
            Tag::Bulk => Kind::Bulk(Span(self.payload)),
            Tag::Array => Kind::Array(self.payload as u32),
        }
    }
}

#[derive(Default)]
pub(in crate::protocol::parser) struct Pool {
    nodes: Box<[cell::Cell<parser::Node>]>,
    free: cell::Cell<Option<parser::Key<parser::Vacant>>>,
}

impl Pool {
    pub(in crate::protocol::parser) fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        let nodes = Box::<[cell::Cell<parser::Node>]>::try_from_fn(capacity, |index| {
            let next = if index + 1 == capacity { 0 } else { index + 1 };
            cell::Cell::new(parser::Node::vacant(parser::Key::new(next as u32)))
        })?;
        Ok(Self {
            nodes,
            free: cell::Cell::new(
                capacity
                    .checked_sub(1)
                    .map(|offset| parser::Key::new(offset as u32)),
            ),
        })
    }

    /// Keys are minted from this allocation and remain inside its closed chain API.
    fn node<S>(&self, key: parser::Key<S>) -> &cell::Cell<parser::Node> {
        unsafe { self.nodes.get_unchecked(key.offset()) }
    }

    pub(in crate::protocol::parser) fn release(&self, tail: Option<parser::Key<parser::Occupied>>) {
        let Some(tail) = tail else {
            return;
        };
        let Some(free) = self.free.get() else {
            self.free.set(Some(tail.vacate()));
            return;
        };
        let tail_ref = self.node(tail);
        let free_ref = self.node(free);
        let last = tail_ref.get();
        let vacant = free_ref.get();
        tail_ref.set(last.with_free(vacant.vacant_next()));
        free_ref.set(vacant.with_free(last.next().vacate()));
        self.free.set(Some(tail.vacate()));
    }

    fn write(&self, key: parser::Key<parser::Occupied>, node: parser::Node) {
        self.node(key).set(node);
    }

    pub(in crate::protocol::parser) fn first(
        &self,
        value: Node<()>,
        retained: &mut u32,
    ) -> Option<parser::Key<parser::Occupied>> {
        let key = self.take()?.occupy();
        self.write(key, value.link(key, retained));
        Some(key)
    }

    pub(in crate::protocol::parser) fn append(
        &self,
        tail: parser::Key<parser::Occupied>,
        value: Node<()>,
        retained: &mut u32,
    ) -> Option<parser::Key<parser::Occupied>> {
        let key = self.take()?.occupy();
        let tail = self.node(tail);
        let node = tail.get();
        tail.set(node.with_next(key));
        self.write(key, value.link(node.next(), retained));
        Some(key)
    }

    fn take(&self) -> Option<parser::Key<parser::Vacant>> {
        let free = self.free.get()?;
        let tail = self.node(free);
        let key = tail.get().vacant_next();
        if key.raw() == free.raw() {
            self.free.set(None);
        } else {
            let next = self.node(key).get().vacant_next();
            tail.set(tail.get().with_free(next));
        }
        Some(key)
    }
}

const _: [(); 4] = [(); mem::size_of::<Key<Vacant>>()];
const _: [(); 4] = [(); mem::size_of::<Key<Occupied>>()];
const _: [(); 4] = [(); mem::size_of::<Option<Key<Vacant>>>()];
const _: [(); 4] = [(); mem::size_of::<Option<Key<Occupied>>>()];
const _: [(); 8] = [(); mem::offset_of!(Node, payload)];
const _: [(); 16] = [(); mem::size_of::<Node<()>>()];
const _: [(); 16] = [(); mem::size_of::<Kind>()];
const _: [(); 16] = [(); mem::size_of::<Node>()];

impl Pool {
    pub(in crate::protocol::parser) fn finish(
        &self,
        tail: Option<Key<Occupied>>,
        len: u32,
    ) -> Tape<'_> {
        Tape {
            pool: mem::MaybeUninit::new(self),
            tail,
            len,
        }
    }
}
