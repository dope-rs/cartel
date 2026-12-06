mod entry;
mod index;

pub(crate) use entry::Entry;
pub(crate) use index::Index;

use crate::port::{
    ready::{
        Error, Part, Policy, layout,
        targets::{Candidate, Sequence},
    },
    sessions::peers::Ready,
};
use cartel_core::reply::{layout::Layout, order::Depth};
use o3::depot::{
    self,
    index::bitmap::{self, Access},
    queue::links,
};
use std::{alloc, cell::Cell, marker, num::NonZero, ptr::NonNull, slice};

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
    /// The allocation was admitted with this exact plan and slot count.
    unsafe fn install(ptr: NonNull<u8>, slots: usize, layout: Self::Layout) -> Self;

    fn pick(&self) -> Option<(links::Index, Self::Rank)>;
    /// # Safety
    /// The caller retains this exact index in the policy's installed slot range.
    unsafe fn rank(&self, index: links::Index) -> Option<Self::Rank>;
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

    unsafe fn install(ptr: NonNull<u8>, slots: usize, offset: usize) -> Self {
        use o3::depot::raw::Word as _;
        // SAFETY: the selected plan bound and aligned exactly this many hooks.
        let hooks: NonNull<links::Hook> = unsafe { ptr.add(offset).cast() };
        for i in 0..slots {
            unsafe {
                hooks
                    .add(i)
                    .write(links::Hook::new(links::Index::from_offset(i)))
            };
        }
        Self {
            hooks,
            head: links::raw::Cycle::new(),
        }
    }

    fn pick(&self) -> Option<(links::Index, Self::Rank)> {
        let first = self.head.first()?;
        // SAFETY: this is the observed front of the retained cycle.
        unsafe { self.head.advance(self, first) };
        Some((first, ()))
    }

    unsafe fn rank(&self, index: links::Index) -> Option<Self::Rank> {
        use o3::depot::raw::Hooks as _;
        index
            .is_linked(unsafe { self.hook_raw(index) })
            .then_some(())
    }

    unsafe fn insert(&self, index: links::Index, rank: Option<Self::Rank>, _: usize) {
        if rank.is_none() {
            unsafe { self.head.push(self, index) };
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
    rank: Cell<Option<NonZero<u32>>>,
}

#[derive(Clone, Copy)]
pub struct Offsets {
    nodes: usize,
    heads: usize,
    words: usize,
    shape: Shape,
}

pub struct Buckets {
    nodes: NonNull<Node>,
    heads: NonNull<links::raw::List>,
    words: NonNull<bitmap::Word>,
    shape: Shape,
    minimum: Cell<Option<NonZero<u32>>>,
}

// SAFETY: this policy initializes exactly shape.words() stationary bitmap words.
unsafe impl depot::raw::Words for Buckets {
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
unsafe impl depot::raw::Hooks for &Buckets {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.nodes.add(index.get()).as_ref() }.hook
    }
}

impl Buckets {
    fn head(&self, rank: NonZero<u32>) -> &links::raw::List {
        // SAFETY: every stored rank comes from a row clamped to this bitmap.
        unsafe { self.heads.add(rank.get() as usize - 1).as_ref() }
    }

    fn first(&self, rank: NonZero<u32>) -> (links::Index, NonZero<u32>) {
        // SAFETY: minimum and bitmap hits refer only to occupied ranks.
        (unsafe { self.head(rank).front_key() }, rank)
    }

    fn next(
        &self,
        index: links::Index,
        rank: NonZero<u32>,
    ) -> Option<(links::Index, NonZero<u32>)> {
        // SAFETY: the caller's current candidate belongs to this rank and plane.
        let node = unsafe { self.nodes.add(index.get()).as_ref() };
        if let Some(next) = node.hook.next_index() {
            return Some((next, rank));
        }
        self.find((), rank.get() as usize)
            .map(|row| self.first(row.position()))
    }

    unsafe fn attach(&self, index: links::Index, row: bitmap::raw::Row<&Self>) {
        let rank = row.position();
        let list = self.head(rank);
        if list.is_empty() {
            row.update::<true>(());
            if self.minimum.get().is_none_or(|old| rank < old) {
                self.minimum.set(Some(rank));
            }
        }
        let node = unsafe { self.nodes.add(index.get()).as_ref() };
        unsafe { depot::raw::Hooks::link_raw(&self, list, index, &node.hook) };
        node.rank.set(Some(rank));
    }
}

impl Order for Buckets {
    const RANKED: bool = true;
    type Layout = Offsets;
    type Rank = NonZero<u32>;
    type End = ();

    fn layout(
        values: alloc::Layout,
        slots: usize,
        replies: Layout,
    ) -> Result<(alloc::Layout, Offsets), Error> {
        let buckets = if slots == 1 {
            NonZero::<u32>::MIN
        } else {
            unsafe { NonZero::new_unchecked(replies.order_limit().get() + 3) }
        };
        let shape = Shape::new(buckets);
        let (layout, nodes) = layout::append::<Node>(values, slots, Part::Nodes)?;
        let (layout, heads) =
            layout::append::<links::raw::List>(layout, shape.bits(), Part::Heads)?;
        let (layout, words) = layout::append::<bitmap::Word>(layout, shape.words(), Part::Words)?;
        Ok((
            layout,
            Offsets {
                nodes,
                heads,
                words,
                shape,
            },
        ))
    }

    unsafe fn install(ptr: NonNull<u8>, slots: usize, offsets: Offsets) -> Self {
        // SAFETY: the original admitted plan supplies all offsets, alignments, and lengths.
        let this = Self {
            nodes: unsafe { ptr.add(offsets.nodes).cast() },
            heads: unsafe { ptr.add(offsets.heads).cast() },
            words: unsafe { ptr.add(offsets.words).cast() },
            shape: offsets.shape,
            minimum: Cell::new(None),
        };
        for i in 0..slots {
            unsafe {
                this.nodes.add(i).write(Node {
                    hook: links::Hook::new(<links::Index as depot::raw::Word>::from_offset(i)),
                    rank: Cell::new(None),
                })
            };
        }
        for i in 0..this.shape.bits() {
            unsafe { this.heads.add(i).write(links::raw::List::new()) };
        }
        for (i, word) in this.shape.fill(bitmap::Fill::Empty).enumerate() {
            unsafe { this.words.add(i).write(word) };
        }
        this
    }

    fn pick(&self) -> Option<(links::Index, Self::Rank)> {
        Some(self.first(self.minimum.get()?))
    }

    unsafe fn rank(&self, index: links::Index) -> Option<Self::Rank> {
        unsafe { self.nodes.add(index.get()).as_ref() }.rank.get()
    }

    unsafe fn insert(&self, index: links::Index, rank: Option<Self::Rank>, depth: usize) {
        let row = bitmap::raw::Row::clamp(self, depth);
        if let Some(rank) = rank {
            if row.position() == rank && self.head(rank).front() == Some(index.get()) {
                return;
            }
            unsafe { self.remove(index, rank) };
        }
        unsafe { self.attach(index, row) };
    }

    unsafe fn remove(&self, index: links::Index, rank: Self::Rank) {
        // SAFETY: rank was issued with the carried membership in this exact queue.
        let row = bitmap::raw::Row::from_source(unsafe { depot::raw::Proof::new((self, rank)) });
        let list = self.head(rank);
        let node = unsafe { self.nodes.add(index.get()).as_ref() };
        unsafe { depot::raw::Hooks::unlink_raw(&self, list, &node.hook) };
        node.rank.set(None);
        if list.is_empty() {
            row.update::<false>(());
            if self.minimum.get() == Some(rank) {
                self.minimum.set(
                    self.find((), rank.get() as usize)
                        .map(|next| next.position()),
                );
            }
        }
    }

    unsafe fn remaining(
        &self,
        index: links::Index,
        rank: Self::Rank,
    ) -> (Option<(links::Index, Self::Rank)>, ()) {
        (self.next(index, rank), ())
    }

    unsafe fn following(
        &self,
        index: links::Index,
        rank: Self::Rank,
        _: &(),
    ) -> Option<(links::Index, Self::Rank)> {
        self.next(index, rank)
    }
}

const _: () = assert!(size_of::<Node>() == 3 * size_of::<u32>());

pub struct Listed<'a, 'd, const ID: u8, P: Policy> {
    table: &'a Index<'d, ID, P>,
    index: links::Index,
    rank: <P::Order as Order>::Rank,
}

struct Remaining<'a, 'd, const ID: u8, P: Policy> {
    table: &'a Index<'d, ID, P>,
    next: Option<(links::Index, <P::Order as Order>::Rank)>,
    end: <P::Order as Order>::End,
}

impl<'a, 'd, const ID: u8, P: Policy> Iterator for Remaining<'a, 'd, ID, P> {
    type Item = Listed<'a, 'd, ID, P>;

    fn next(&mut self) -> Option<Self::Item> {
        let (index, rank) = self.next?;
        // SAFETY: both the cursor and its current member retain the issuing table.
        self.next = unsafe { self.table.order.following(index, rank, &self.end) };
        Some(Listed {
            table: self.table,
            index,
            rank,
        })
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Listed<'a, 'd, ID, P> {
    pub(in crate::port) fn first(table: &'a Index<'d, ID, P>) -> Option<Self> {
        let (index, rank) = table.order.pick()?;
        Some(Self { table, index, rank })
    }

    pub(in crate::port) fn current(entry: Entry<'a, 'd, ID, P>) -> Option<Self> {
        let table = &entry.core.index;
        let index = entry.index;
        // SAFETY: the admitted physical index and its rank belong to this table.
        let rank = unsafe { table.order.rank(index) }?;
        Some(Self { table, index, rank })
    }

    pub(in crate::port) fn detach(self) {
        // SAFETY: the admission turn consumes its actual member in the original table.
        unsafe { self.table.order.remove(self.index, self.rank) };
    }
}

impl<'p, 'd: 'p, const ID: u8, P: Policy> Candidate<'p, 'd, ID, P> for Listed<'p, 'd, ID, P> {
    type State = Sequence;

    fn ready(&self) -> Ready<'p, 'd, ID, Sequence> {
        // SAFETY: only this table's admitted rank or its own cursor constructs a candidate.
        let slot = unsafe { self.table.values().get_unchecked(self.index.get()) };
        Ready {
            slot,
            proof: marker::PhantomData,
        }
    }

    fn remaining(self) -> impl Iterator<Item = Self> {
        // SAFETY: the consumed member retains the issuing table and exact rank.
        let (next, end) = unsafe { self.table.order.remaining(self.index, self.rank) };
        Remaining {
            table: self.table,
            next,
            end,
        }
    }

    fn publish(self, ready: Ready<'p, 'd, ID, Sequence>, depth: Depth) {
        if P::Order::RANKED {
            let load = depth.get() + ready.slot.barriers();
            // SAFETY: this selected member retains its table, index and rank.
            unsafe { self.table.order.insert(self.index, Some(self.rank), load) };
        }
        ready.wake();
    }
}

const _: () = {
    use crate::port::ready::{LeastLoad, RoundRobin};
    assert!(size_of::<Entry<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, LeastLoad>>() == 2 * size_of::<usize>());
};
