use crate::protocol::parser::{self, Kind, Span};
use o3::alloc::{self, BoxSliceExt};
use std::{cell, marker, mem, num};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Key<S> {
    raw: num::NonZero<u32>,
    state: marker::PhantomData<S>,
}

#[derive(Clone, Copy)]
pub(super) enum Vacant {}

#[derive(Clone, Copy)]
pub(super) enum Occupied {}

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
pub(super) enum Tag {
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
pub(super) struct Node<L = num::NonZero<u32>> {
    next: L,
    tag: Tag,
    payload: u64,
}

impl From<Kind> for Node<()> {
    fn from(value: Kind) -> Self {
        let (tag, payload) = match value {
            Kind::Nil => (Tag::Nil, 0),
            Kind::Ok => (Tag::Ok, 0),
            Kind::Status(span) => (Tag::Status, span.stored()),
            Kind::Error(span) => (Tag::Error, span.stored()),
            Kind::Integer(value) => (Tag::Integer, value as u64),
            Kind::Bulk(span) => (Tag::Bulk, span.stored()),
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
    pub(super) fn parts(self) -> (Tag, i64) {
        (self.tag, self.payload as i64)
    }

    pub(super) fn span(self) -> Option<Span> {
        match self.tag {
            Tag::Status | Tag::Error | Tag::Bulk => Some(Span::from_stored(self.payload)),
            _ => None,
        }
    }

    pub(super) fn children(self) -> Option<num::NonZero<u32>> {
        match self.tag {
            Tag::Array => num::NonZero::new(self.payload as u32),
            _ => None,
        }
    }

    fn link(self, next: Key<Occupied>, retained: &mut u32) -> Node {
        if let Some(span) = self.span() {
            *retained = (*retained).max(span.parts().1 as u32);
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

    pub(super) const fn next(self) -> Key<Occupied> {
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

    pub(super) fn with_float(mut self, value: f64) -> Self {
        self.payload = value.to_bits();
        self
    }

    pub(super) const fn payload(self) -> u64 {
        self.payload
    }

    pub(super) const fn is_nil(self) -> bool {
        matches!(self.tag, Tag::Nil)
    }

    pub(super) const fn maybe_span(self) -> Option<Span> {
        match self.tag {
            Tag::Bulk => Some(Span::from_stored(self.payload)),
            _ => None,
        }
    }

    pub(super) fn kind(self) -> Kind {
        match self.tag {
            Tag::Nil => Kind::Nil,
            Tag::Ok => Kind::Ok,
            Tag::Status => Kind::Status(Span::from_stored(self.payload)),
            Tag::Error => Kind::Error(Span::from_stored(self.payload)),
            Tag::Integer => Kind::Integer(self.payload as i64),
            Tag::Bulk => Kind::Bulk(Span::from_stored(self.payload)),
            Tag::Array => Kind::Array(self.payload as u32),
        }
    }
}

#[derive(Default)]
pub(super) struct Pool {
    nodes: Box<[cell::Cell<parser::Node>]>,
    free: cell::Cell<Option<parser::Key<parser::Vacant>>>,
}

impl Pool {
    pub(super) fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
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
    pub(super) fn node<S>(&self, key: parser::Key<S>) -> &cell::Cell<parser::Node> {
        unsafe { self.nodes.get_unchecked(key.offset()) }
    }

    pub(super) fn release(&self, tail: Option<parser::Key<parser::Occupied>>) {
        let Some(tail) = tail else {
            return;
        };
        let Some(free) = self.free.get() else {
            self.free.set(Some(tail.vacate()));
            return;
        };
        let head = self.node(tail).get().next();
        let first = self.node(free).get().vacant_next();
        let tail_ref = self.node(tail);
        tail_ref.set(tail_ref.get().with_free(first));
        let free_ref = self.node(free);
        free_ref.set(free_ref.get().with_free(head.vacate()));
        self.free.set(Some(tail.vacate()));
    }

    pub(super) fn write(&self, key: parser::Key<parser::Occupied>, node: parser::Node) {
        self.node(key).set(node);
    }

    pub(super) fn first(
        &self,
        value: Node<()>,
        retained: &mut u32,
    ) -> Option<parser::Key<parser::Occupied>> {
        let key = self.take()?.occupy();
        self.write(key, value.link(key, retained));
        Some(key)
    }

    pub(super) fn append(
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
