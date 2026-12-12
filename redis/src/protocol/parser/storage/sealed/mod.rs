use crate::protocol::parser::{self, Kind, Span, storage::Error};
use o3::alloc::{self, array};
use std::{cell, marker, mem, num, ops, ptr};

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
    const fn from_raw(raw: num::NonZero<u32>) -> Self {
        Self {
            raw,
            state: marker::PhantomData,
        }
    }

    fn offset(self) -> usize {
        self.raw.get() as usize - 1
    }
}

impl Key<Vacant> {
    const fn occupy(self) -> Key<Occupied> {
        Key::from_raw(self.raw)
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
    Boolean,
    Double,
    BigNumber,
    Verbatim,
    Map,
    Set,
    Attribute,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::protocol::parser) struct Node<L = num::NonZero<u32>> {
    next: L,
    tag: Tag,
    payload: u64,
}

impl Node<()> {
    pub(in crate::protocol::parser) fn atom(tag: Tag, payload: u64) -> Self {
        Self::new((), tag, payload)
    }

    pub(in crate::protocol::parser) fn group(tag: Tag, len: u32) -> Self {
        Self::atom(tag, u64::from(len))
    }
}

impl Node {
    pub(in crate::protocol::parser) const fn next(self) -> Key<Occupied> {
        Key::from_raw(self.next)
    }

    pub(in crate::protocol::parser) fn with_float(mut self, value: f64) -> Self {
        self.payload = value.to_bits();
        self
    }

    pub(in crate::protocol::parser) const fn bulk(self) -> Option<Span> {
        match self.tag {
            Tag::Bulk => Some(Span(self.payload)),
            _ => None,
        }
    }

    pub(in crate::protocol::parser) const fn children(self) -> u32 {
        match self.tag {
            Tag::Array | Tag::Map | Tag::Set | Tag::Attribute => self.payload as u32,
            _ => 0,
        }
    }
}

impl From<Node> for Node<()> {
    fn from(node: Node) -> Self {
        Self::new((), node.tag, node.payload)
    }
}

impl<L> Node<L> {
    fn new(next: L, tag: Tag, payload: u64) -> Self {
        Self { next, tag, payload }
    }

    pub(in crate::protocol::parser) const fn payload(&self) -> u64 {
        self.payload
    }

    pub(in crate::protocol::parser) const fn tag(&self) -> Tag {
        self.tag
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
            Tag::Boolean => Kind::Boolean(self.payload != 0),
            Tag::Double => Kind::Double(f64::from_bits(self.payload)),
            Tag::BigNumber => Kind::BigNumber(Span(self.payload)),
            Tag::Verbatim => Kind::Verbatim(Span(self.payload)),
            Tag::Map => Kind::Map(self.payload as u32),
            Tag::Set => Kind::Set(self.payload as u32),
            Tag::Attribute => Kind::Attribute(self.payload as u32),
        }
    }
}

type Slot = cell::Cell<Node<Option<num::NonZero<u32>>>>;

#[repr(C)]
pub(in crate::protocol::parser) struct Ends {
    pub(in crate::protocol::parser) last: Key<Occupied>,
    first: Key<Occupied>,
}

#[derive(Default)]
pub(in crate::protocol::parser) struct Pool {
    nodes: Box<[Slot]>,
    free: cell::Cell<Option<parser::Key<parser::Vacant>>>,
}

impl Pool {
    pub(in crate::protocol::parser) fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(capacity, ())?);
        let nodes: Box<[Slot]> = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index();
                    let next = (index + 1 < capacity)
                        .then(|| num::NonZero::<u32>::MIN.saturating_add(index as u32 + 1));
                    vacant.insert(cell::Cell::new(Node::new(next, Tag::Nil, Span::NIL)))
                }
                ops::ControlFlow::Break(block) => break block.into_boxed(),
            };
        };
        Ok(Self {
            nodes,
            free: cell::Cell::new(
                (capacity != 0).then_some(Key::from_raw(num::NonZero::<u32>::MIN)),
            ),
        })
    }

    /// Keys are minted from this allocation and remain inside its closed chain API.
    fn slot<S>(&self, key: Key<S>) -> &Slot {
        unsafe { self.nodes.get_unchecked(key.offset()) }
    }

    fn node(&self, key: Key<Occupied>) -> &cell::Cell<Node> {
        // SAFETY: The tape borrow keeps this slot occupied, with a nonzero link.
        // The link's Some representation and all other repr(C) fields have identical layouts.
        unsafe { &*ptr::from_ref(self.slot(key)).cast() }
    }

    fn relink(&self, key: Key<Occupied>, next: Option<num::NonZero<u32>>) {
        self.slot(key).update(|node| Node { next, ..node });
    }

    pub(in crate::protocol::parser) fn release(&self, ends: Option<&Ends>) {
        if let Some(Ends { last, first }) = ends {
            self.relink(*last, self.free.get().map(|key| key.raw));
            self.free.set(Some(Key::from_raw(first.raw)));
        }
    }

    pub(in crate::protocol::parser) fn append(
        &self,
        ends: &mut Option<Ends>,
        value: Node<()>,
    ) -> Result<(), Error> {
        let free = self.free.get().ok_or(Error::Full)?;
        let slot = self.slot(free);
        self.free.set(slot.get().next.map(Key::from_raw));
        let key = free.occupy();
        let next = Some(free.raw);
        match ends {
            Some(ends) => self.relink(mem::replace(&mut ends.last, key), next),
            None => {
                *ends = Some(Ends {
                    last: key,
                    first: key,
                })
            }
        }
        slot.set(Node::new(next, value.tag, value.payload));
        Ok(())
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
const _: [(); 16] = [(); mem::size_of::<Slot>()];

impl Pool {
    pub(in crate::protocol::parser) fn finish(&self, ends: Option<Ends>) -> Tape<'_> {
        Tape {
            pool: mem::MaybeUninit::new(self),
            ends,
        }
    }
}
