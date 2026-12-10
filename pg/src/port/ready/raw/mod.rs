mod entry;
mod index;

pub(crate) use entry::Entry;
pub(crate) use index::Index;

use crate::{
    api,
    port::{
        ready::{
            Error, Part, PickPolicy, Policy, layout,
            targets::{Candidate, Sequence},
        },
        sessions::{
            Shared,
            peers::{Kind, Ready, Slot},
        },
    },
};
use cartel_core::reply::{layout::Layout, order::Depth};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::depot::{
    self,
    index::bitmap::{self, Access},
    queue::links,
};
use std::{alloc, cell::Cell, iter, marker, num::NonZero, ptr::NonNull, slice};

/// Storage and transitions belonging to one installed policy.
#[doc(hidden)]
pub trait Order: Sized {
    const RANKED: bool;
    type Layout: Copy;
    type Rank: Copy;
    type End;

    fn layout(
        values: alloc::Layout,
        slots: usize,
        replies: Layout,
    ) -> Result<(alloc::Layout, Self::Layout), Error>;

    /// # Safety
    /// The allocation was admitted with this plan. Initialize its slots before use.
    unsafe fn install(ptr: NonNull<u8>, layout: Self::Layout) -> Self;
    /// # Safety
    /// This admitted index is exclusively vacant in the installed allocation.
    unsafe fn initialize(&self, index: links::Index);

    fn pick(&self) -> Option<(links::Index, Self::Rank)>;
    /// # Safety
    /// The index is a member of this policy's ready order.
    unsafe fn member(&self, index: links::Index) -> (links::Index, Self::Rank);
    /// # Safety
    /// None proves detached membership; Some retains the exact current rank.
    unsafe fn insert(&self, index: links::Index, rank: Option<Self::Rank>, depth: usize);
    unsafe fn remove(&self, index: links::Index, rank: Self::Rank);
    unsafe fn remaining(
        &self,
        index: links::Index,
        rank: Self::Rank,
    ) -> (Option<(links::Index, Self::Rank)>, Self::End);
    unsafe fn following(
        &self,
        index: links::Index,
        rank: Self::Rank,
        end: &Self::End,
    ) -> Option<(links::Index, Self::Rank)>;
}

pub struct Round {
    hooks: NonNull<links::Hook>,
    head: links::raw::Cycle,
}

// SAFETY: this plane is the fixed hook array of its original ready slots.
unsafe impl depot::raw::Hooks for Round {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        unsafe { self.hooks.add(index.get()).as_ref() }
    }
}

impl Order for Round {
    const RANKED: bool = false;
    type Layout = usize;
    type Rank = ();
    type End = links::Index;

    fn layout(
        values: alloc::Layout,
        slots: usize,
        _: Layout,
    ) -> Result<(alloc::Layout, usize), Error> {
        layout::append::<links::Hook>(values, slots, Part::Nodes)
    }

    unsafe fn install(ptr: NonNull<u8>, offset: usize) -> Self {
        Self {
            hooks: unsafe { ptr.add(offset).cast() },
            head: links::raw::Cycle::new(),
        }
    }

    unsafe fn initialize(&self, index: links::Index) {
        unsafe { self.hooks.add(index.get()).write(links::Hook::new(index)) };
    }

    fn pick(&self) -> Option<(links::Index, Self::Rank)> {
        let first = self.head.first()?;
        // SAFETY: this is the observed front of the retained cycle.
        unsafe { self.head.advance(self, first) };
        Some((first, ()))
    }

    unsafe fn member(&self, index: links::Index) -> (links::Index, ()) {
        (index, ())
    }

    unsafe fn insert(&self, index: links::Index, rank: Option<Self::Rank>, _: usize) {
        if rank.is_none() {
            unsafe {
                let hook = depot::raw::Hooks::hook_raw(self, index);
                self.head.push(self, links::raw::Detached::new(hook, index));
            }
        }
    }

    unsafe fn remove(&self, index: links::Index, (): ()) {
        unsafe { self.head.unlink::<false, 0>(self, index) };
    }

    unsafe fn remaining(
        &self,
        first: links::Index,
        (): (),
    ) -> (Option<(links::Index, Self::Rank)>, links::Index) {
        (
            self.head
                .first()
                .filter(|index| *index != first)
                .map(|index| (index, ())),
            first,
        )
    }

    unsafe fn following(
        &self,
        index: links::Index,
        (): (),
        first: &links::Index,
    ) -> Option<(links::Index, Self::Rank)> {
        let next = unsafe { self.head.advance(self, index) };
        (next != *first).then_some((next, ()))
    }
}

type Shape = bitmap::Shape<NonZero<u32>>;

struct Node {
    hook: links::Hook,
    rank: Cell<NonZero<u32>>,
}

#[derive(Clone, Copy)]
pub struct Offsets<const RINGS: usize = 0> {
    nodes: usize,
    heads: usize,
    words: usize,
    shape: Shape,
    rings: [usize; RINGS],
}

pub struct Buckets<const RINGS: usize = 0> {
    nodes: NonNull<Node>,
    heads: NonNull<links::raw::List>,
    words: NonNull<bitmap::Word>,
    shape: Shape,
    minimum: Cell<Option<NonZero<u32>>>,
    rings: [Round; RINGS],
    mode: [Cell<PickPolicy>; RINGS],
}

// SAFETY: this policy initializes exactly shape.words() stationary bitmap words.
unsafe impl<const RINGS: usize> depot::raw::Words for Buckets<RINGS> {
    type Plane = ();
    type Size = NonZero<u32>;

    fn shape(&self) -> Shape {
        self.shape
    }

    fn words(&self, (): ()) -> &[bitmap::Word] {
        unsafe { slice::from_raw_parts(self.words.as_ptr(), self.shape.words()) }
    }
}

// SAFETY: each allocation index maps to its own fixed hook; mutation is confined to this plane.
unsafe impl<const RINGS: usize> depot::raw::Hooks for Buckets<RINGS> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.node(index) }.hook
    }
}

impl<const RINGS: usize> Buckets<RINGS> {
    fn round(&self) -> Option<&Round> {
        let ring = self.rings.first()?;
        (self.mode[0].get() == PickPolicy::RoundRobin).then_some(ring)
    }

    unsafe fn node(&self, index: links::Index) -> &Node {
        unsafe { self.nodes.add(index.get()).as_ref() }
    }

    fn head(&self, rank: NonZero<u32>) -> &links::raw::List {
        // SAFETY: every stored rank comes from a row clamped to this bitmap.
        unsafe { self.heads.add(rank.get() as usize - 1).as_ref() }
    }

    fn first(&self, rank: NonZero<u32>) -> (links::Index, NonZero<u32>) {
        // SAFETY: minimum and bitmap hits refer only to occupied ranks.
        (unsafe { self.head(rank).front_key() }, rank)
    }

    fn next_rank(&self, rank: NonZero<u32>) -> Option<NonZero<u32>> {
        self.find((), rank.get() as usize).map(|row| row.position())
    }

    unsafe fn detach(&self, node: &Node, rank: NonZero<u32>) {
        let list = self.head(rank);
        unsafe { depot::raw::Hooks::unlink_raw(self, list, &node.hook) };
        if list.is_empty() {
            // SAFETY: this node's old membership supplies the exact bitmap row.
            let row =
                bitmap::raw::Row::from_source(unsafe { depot::raw::Proof::new((self, rank)) });
            row.update::<false>(());
            if self.minimum.get() == Some(rank) {
                self.minimum.set(self.next_rank(rank));
            }
        }
    }
}

impl<const RINGS: usize> Order for Buckets<RINGS> {
    const RANKED: bool = true;
    type Layout = Offsets<RINGS>;
    type Rank = NonZero<u32>;
    type End = [Option<links::Index>; RINGS];

    fn layout(
        values: alloc::Layout,
        slots: usize,
        replies: Layout,
    ) -> Result<(alloc::Layout, Self::Layout), Error> {
        let buckets = if slots == 1 {
            NonZero::<u32>::MIN
        } else {
            unsafe { NonZero::new_unchecked(replies.order_limit().get() + 3) }
        };
        let shape = Shape::new(buckets);
        let (layout, nodes) = layout::append::<Node>(values, slots, Part::Nodes)?;
        let (layout, heads) =
            layout::append::<links::raw::List>(layout, shape.bits(), Part::Heads)?;
        let (mut layout, words) =
            layout::append::<bitmap::Word>(layout, shape.words(), Part::Words)?;
        let mut rings = [0; RINGS];
        for offset in &mut rings {
            (layout, *offset) = Round::layout(layout, slots, replies)?;
        }
        Ok((
            layout,
            Offsets {
                nodes,
                heads,
                words,
                shape,
                rings,
            },
        ))
    }

    unsafe fn install(ptr: NonNull<u8>, offsets: Self::Layout) -> Self {
        // SAFETY: the original admitted plan supplies all offsets, alignments, and lengths.
        unsafe {
            let this = Self {
                nodes: ptr.add(offsets.nodes).cast(),
                heads: ptr.add(offsets.heads).cast(),
                words: ptr.add(offsets.words).cast(),
                shape: offsets.shape,
                minimum: Cell::new(None),
                rings: offsets.rings.map(|offset| Round::install(ptr, offset)),
                mode: [const { Cell::new(PickPolicy::RoundRobin) }; RINGS],
            };
            for i in 0..this.shape.bits() {
                this.heads.add(i).write(links::raw::List::new());
            }
            for (i, word) in this.shape.fill(bitmap::Fill::Empty).enumerate() {
                this.words.add(i).write(word);
            }
            this
        }
    }

    unsafe fn initialize(&self, index: links::Index) {
        unsafe {
            self.nodes.add(index.get()).write(Node {
                hook: links::Hook::new(index),
                rank: Cell::new(NonZero::<u32>::MIN),
            });
            for ring in &self.rings {
                ring.initialize(index);
            }
        }
    }

    fn pick(&self) -> Option<(links::Index, Self::Rank)> {
        if let Some(ring) = self.round() {
            return Some(unsafe { self.member(ring.pick()?.0) });
        }
        Some(self.first(self.minimum.get()?))
    }

    unsafe fn member(&self, index: links::Index) -> (links::Index, Self::Rank) {
        (index, unsafe { self.node(index) }.rank.get())
    }

    unsafe fn insert(&self, index: links::Index, prior: Option<Self::Rank>, depth: usize) {
        let row = bitmap::raw::Row::clamp(self, depth);
        let rank = row.position();
        let list = self.head(rank);
        let node = unsafe { self.node(index) };
        if prior == Some(rank) {
            if node.hook.prev_index().is_none() {
                return;
            }
            unsafe { depot::raw::Hooks::unlink_raw(self, list, &node.hook) };
        } else {
            if list.is_empty() {
                row.update::<true>(());
                if self.minimum.get().is_none_or(|old| rank < old) {
                    self.minimum.set(Some(rank));
                }
            }
            if let Some(old) = prior {
                unsafe { self.detach(node, old) };
            } else if let Some(ring) = self.rings.first() {
                unsafe { ring.insert(index, None, depth) };
            }
            node.rank.set(rank);
        }
        unsafe { depot::raw::Hooks::link_raw(self, list, index, &node.hook) };
    }

    unsafe fn remove(&self, index: links::Index, rank: Self::Rank) {
        if let Some(ring) = self.rings.first() {
            unsafe { ring.remove(index, ()) };
        }
        unsafe { self.detach(self.node(index), rank) };
    }

    unsafe fn remaining(
        &self,
        index: links::Index,
        rank: Self::Rank,
    ) -> (Option<(links::Index, Self::Rank)>, Self::End) {
        if let Some(ring) = self.round() {
            let (next, end) = unsafe { ring.remaining(index, ()) };
            return (
                next.map(|(next, ())| unsafe { self.member(next) }),
                [Some(end); RINGS],
            );
        }
        let end = [None; RINGS];
        (unsafe { self.following(index, rank, &end) }, end)
    }

    unsafe fn following(
        &self,
        index: links::Index,
        rank: Self::Rank,
        end: &Self::End,
    ) -> Option<(links::Index, Self::Rank)> {
        if let Some(Some(first)) = end.first() {
            let (next, ()) = unsafe { self.rings[0].following(index, (), first) }?;
            return Some(unsafe { self.member(next) });
        }
        let hook = unsafe { depot::raw::Hooks::hook_raw(self, index) };
        if let Some(next) = hook.next_index() {
            return Some((next, rank));
        }
        Some(self.first(self.next_rank(rank)?))
    }
}

const _: () = assert!(size_of::<Node>() == 3 * size_of::<u32>());

pub struct Listed<'a, 'd, const ID: u8, P: Policy> {
    table: &'a Index<'d, ID, P>,
    member: (links::Index, <P::Order as Order>::Rank),
}

impl<'a, 'd, const ID: u8, P: Policy> Listed<'a, 'd, ID, P> {
    pub(in crate::port) fn first(table: &'a Index<'d, ID, P>) -> Option<Self> {
        let member = table.order.pick()?;
        Some(Self { table, member })
    }

    pub(in crate::port) fn pinned(
        core: &'a Shared<'d, ID, P>,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Option<Self>, api::Target<'d, ID>> {
        let error = api::Target::new(id);
        let entry = Entry::lookup(core, id.index().into()).ok_or(error)?;
        let Some((Kind::Shared, recv)) = entry.slot().access(id) else {
            return Err(error);
        };
        // SAFETY: a shared, nonreceiving slot is listed until its next synchronous transition.
        Ok((!recv).then(|| unsafe { Self::current(entry) }))
    }

    /// # Safety
    /// This entry retains membership from its shared, nonreceiving phase.
    unsafe fn current(entry: Entry<'a, 'd, ID, P>) -> Self {
        let table = &entry.core.index;
        let member = unsafe { table.order.member(entry.index) };
        Self { table, member }
    }

    pub(in crate::port) fn detach(self) {
        // SAFETY: the admission turn consumes its actual member in the original table.
        let (index, rank) = self.member;
        unsafe { self.table.order.remove(index, rank) };
    }

    fn reweight(&self, slot: &Slot<'d, ID>, depth: Depth) {
        if P::Order::RANKED {
            let load = depth.get() + slot.barriers();
            // SAFETY: the member retains its table, index and current rank.
            let (index, rank) = self.member;
            unsafe { self.table.order.insert(index, Some(rank), load) };
        }
    }
}

impl<'p, 'd: 'p, const ID: u8, P: Policy> Candidate<'p, 'd, ID, P> for Listed<'p, 'd, ID, P> {
    type State = Sequence;

    fn ready(&self) -> Ready<'p, 'd, ID, Sequence> {
        // SAFETY: only this table's admitted rank or its own cursor constructs a candidate.
        let slot = unsafe { self.table.values().get_unchecked(self.member.0.get()) };
        Ready {
            slot,
            proof: marker::PhantomData,
        }
    }

    fn remaining(self) -> impl Iterator<Item = Self> {
        // SAFETY: the consumed member retains the issuing table and exact rank.
        let (index, rank) = self.member;
        let (next, end) = unsafe { self.table.order.remaining(index, rank) };
        let table = self.table;
        iter::successors(next, move |&(index, rank)| unsafe {
            table.order.following(index, rank, &end)
        })
        .map(move |member| Self { table, member })
    }

    fn publish(self, ready: Ready<'p, 'd, ID, Sequence>, depth: Depth) {
        self.reweight(ready.slot, depth);
        ready.wake();
    }
}

const _: () = {
    use crate::port::ready::{LeastLoad, RoundRobin};
    assert!(size_of::<Entry<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, LeastLoad>>() == 2 * size_of::<usize>());
};
