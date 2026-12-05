use crate::protocol::parser::{self, Key, Occupied};
use crate::protocol::{
    self,
    parser::{Kind, Span, storage},
};
use crate::value::{
    self,
    list::{bulks, pair},
    reply::Expectation,
    scalar,
};
use cartel_core::reply::{retain, usage};
use groups::{Batch, fault::Fault};
use o3::{
    alloc,
    buffer::{
        self, resident,
        storage::{AllocError, Shared},
    },
    mem::{Rejected, slot},
};
use std::{marker, mem, num, ops::ControlFlow};

mod groups;
mod iter;
mod plan;
pub mod raw;
mod reply;
pub(super) mod start;

pub use groups::Groups;
pub use iter::Iter;
pub use plan::Plan;
pub use reply::Reply;

#[derive(Debug)]
pub enum Error {
    Username(AllocError),
    Password(alloc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Step {
    Authenticate,
    Select,
    SetClientName,
    Eval,
}

#[derive(Clone, Copy)]
pub enum Bulk<const W: usize> {}

#[derive(Clone, Copy)]
pub enum Maybe {}

#[derive(Clone, Copy)]
pub enum Scored<const TEXT: bool = false> {}

pub(crate) struct Selected<'d, const N: usize> {
    frame: Shared<resident::State<'d>>,
    spans: [Span; N],
}

/// One retained bulk batch carrying its exact cardinality.
pub struct Exact<'s, 'arena, 'region, const N: usize> {
    batch: Batch<'s, 'arena, 'region>,
    first: Key<Occupied>,
}

/// The current row and destruction authority for its unchanged reply.
pub struct Row<'p, 's, 'arena, 'region, const W: usize> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
    cursor: storage::Cursor<Bulk<W>>,
    spans: [Span; W],
}

/// One exact owner and its current selected fields.
pub struct ExactRow<'s, 'arena, 'region, const N: usize, const W: usize = N, const NEXT: usize = 0>
{
    owner: Exact<'s, 'arena, 'region, N>,
    spans: [Span; W],
    after: [Key<Occupied>; NEXT],
}

pub struct Tail<'a, 's, 'd, R> {
    source: &'a Array<'s, 'd>,
    selected: &'a mut Span,
    next: Key<Occupied>,
    remaining: marker::PhantomData<fn() -> R>,
}

/// A prior pair retained only after an actual application failure.
pub struct Remembered<'p, 's, 'arena, 'region, E> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, 2>>,
    cursor: storage::Cursor<Bulk<2>>,
    spans: [Span; 2],
    index: usize,
    error: E,
}

pub struct PendingRow<'a, 'p, 's, 'arena, 'region, E> {
    pending: &'a mut Remembered<'p, 's, 'arena, 'region, E>,
    spans: [Span; 2],
}

type Stored<'s, 'd> = value::Event<Shared<resident::State<'d>>, Array<'s, 'd>>;
type ReplyNode<'s, 'arena, 'region> = retain::raw::Node<
    'arena,
    'region,
    Stored<'s, 'region>,
    usage::Counted,
    retain::Held<'arena, 'region>,
>;

pub struct Array<'s, 'd> {
    frame: Shared<resident::State<'d>>,
    nodes: storage::Tape<'s>,
    len: u32,
}

impl Array<'_, '_> {
    pub fn len(&self) -> usize {
        self.len as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn node_count(&self) -> u32 {
        self.nodes.len
    }
}

const _: [(); 2 * mem::size_of::<usize>()] = [(); mem::size_of::<Reader<'_, '_, '_>>()];

fn bytes(frame: &[u8], span: Span) -> &[u8] {
    // SAFETY: each private caller uses its original immutable frame and span.
    unsafe { frame.get_unchecked(span.range()) }
}

fn project<'d>(mut frame: Shared<resident::State<'d>>, span: Span) -> Shared<resident::State<'d>> {
    // SAFETY: each private caller consumes the frame which admitted this span.
    buffer::raw::Store::project(unsafe {
        buffer::raw::Input::from_parts(&mut frame, span.range())
    });
    frame
}

/// A borrowed cursor over the validated children of one array.
pub struct Reader<'a, 's, 'd> {
    source: &'a Array<'s, 'd>,
    cursor: storage::Cursor,
}

impl<'a> Reader<'a, '_, '_> {
    pub fn next_event(&mut self) -> Option<value::Event<&'a [u8], usize>> {
        let value = self.source.nodes.event(&mut self.cursor)?;
        Some(match value {
            Kind::Nil => value::Event::Nil,
            Kind::Ok => value::Event::Ok,
            Kind::Status(span) => value::Event::Status(self.source.slice(span)),
            Kind::Error(span) => value::Event::Error(self.source.slice(span)),
            Kind::Integer(value) => value::Event::Integer(value),
            Kind::Bulk(span) => value::Event::Bulk(self.source.slice(span)),
            Kind::Array(len) => value::Event::Array(len as usize),
        })
    }

    pub fn finish(self) -> Result<(), protocol::Error> {
        match num::NonZero::<u32>::new(self.cursor.remaining()) {
            None => Ok(()),
            Some(left) => Err(protocol::Error::Values { remaining: left }),
        }
    }
}

impl<'s, 'd> Array<'s, 'd> {
    pub fn reader(&self) -> Reader<'_, 's, 'd> {
        Reader {
            source: self,
            cursor: self.nodes.cursor(),
        }
    }
}

fn values<'a, const W: usize>(
    frame: &'a Shared<resident::State<'_>>,
    spans: [Span; W],
) -> [&'a [u8]; W] {
    spans.map(|span| bytes(frame.as_ref(), span))
}

fn take<'arena, 'region>(
    stored: Array<'_, 'region>,
    keep: retain::Held<'arena, 'region>,
    span: Span,
) -> value::Bytes<'arena, 'region> {
    let Array { frame, nodes, .. } = stored;
    let frame = project(frame, span);
    let value = value::Bytes::new(frame, keep.into_parts().0);
    drop(nodes);
    value
}

impl<'s, 'region> Array<'s, 'region> {
    fn slice(&self, span: Span) -> &[u8] {
        bytes(self.frame.as_ref(), span)
    }

    fn number(&self, value: Kind) -> Result<f64, Fault> {
        match value {
            Kind::Bulk(span) | Kind::Status(span) => scalar::parse_float(self.slice(span))
                .map_err(|reason| Fault::Float { span, reason }),
            Kind::Integer(value) => Ok(value as f64),
            actual => Err(Fault::expected(Expectation::Float, actual)),
        }
    }

    fn number_next(&self, key: Key<Occupied>) -> Result<Key<Occupied>, Fault> {
        let node = self.nodes.read(key);
        let value = self.number(node.kind())?;
        self.nodes.write(key, node.with_float(value));
        Ok(node.next())
    }
}

impl<const N: usize> Selected<'_, N> {
    pub(crate) fn values(&self) -> [&[u8]; N] {
        values(&self.frame, self.spans)
    }
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn as_array(&self) -> [&[u8]; N] {
        // SAFETY: exact positive cardinality admits this original Array field.
        let stored = unsafe { self.batch.array.assume_init().as_ref() };
        let mut next = self.first;
        values(&stored.frame, stored.nodes.bulks::<N>(&mut next))
    }
}

impl<'p, 's, 'arena, 'region, const W: usize> Row<'p, 's, 'arena, 'region, W> {
    fn next(
        owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
        mut cursor: storage::Cursor<Bulk<W>>,
    ) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        match cursor.pop() {
            Some(next) => {
                // SAFETY: this positive cursor was validated for the owned Node's Array.
                let stored = unsafe { owner.batch.array.assume_init().as_ref() };
                let spans = stored.nodes.bulks::<W>(next);
                ControlFlow::Continue(Self {
                    owner,
                    cursor,
                    spans,
                })
            }
            None => ControlFlow::Break(owner),
        }
    }

    pub fn values(&self) -> [&[u8]; W] {
        values(
            &unsafe { self.owner.batch.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn index(&self) -> usize {
        self.owner.len() - self.cursor.remaining() as usize - 1
    }

    pub fn advance(self) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        Self::next(self.owner, self.cursor)
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let owner = self.owner.into_inner();
        // SAFETY: this row carries the sole live Array field and ends all loans.
        let (stored, keep) = unsafe { owner.batch.into_parts() };
        failure(stored, keep, self.spans, error)
    }
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        Groups {
            batch: self.batch,
            cursor: storage::Cursor {
                next: mem::MaybeUninit::new(self.first),
                remaining: N as u32,
                state: marker::PhantomData,
            },
        }
    }

    pub fn select<const W: usize, const NEXT: usize>(
        self,
    ) -> ExactRow<'s, 'arena, 'region, N, W, NEXT> {
        const {
            assert!(N > 0 && ((W == N && NEXT == 0) || (W == 1 && NEXT == 1)));
        };
        let mut next = self.first;
        // SAFETY: the exact width admits these fields of this same live Array.
        let spans = unsafe { self.batch.array.assume_init().as_ref() }
            .nodes
            .bulks::<W>(&mut next);
        ExactRow {
            owner: self,
            spans,
            after: [next; NEXT],
        }
    }
}

impl<'s, 'arena, 'region, const N: usize, const W: usize, const NEXT: usize>
    ExactRow<'s, 'arena, 'region, N, W, NEXT>
{
    pub fn values(&self) -> [&[u8]; W] {
        values(
            &unsafe { self.owner.batch.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn into_inner(self) -> Exact<'s, 'arena, 'region, N> {
        self.owner
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let owner = self.owner;
        // SAFETY: this row owns the selected Array and ends all field loans.
        let (stored, keep) = unsafe { owner.batch.into_parts() };
        failure(stored, keep, self.spans, error)
    }
}

trait Count {
    const LEN: usize;
}

impl Count for () {
    const LEN: usize = 0;
}

impl<R: Count> Count for (R,) {
    const LEN: usize = R::LEN + 1;
}

impl<'s, 'arena, 'region, const N: usize> ExactRow<'s, 'arena, 'region, N, 1, 1> {
    pub fn take<E>(self, error: E) -> Rejected<value::Bytes<'arena, 'region>, E> {
        let [span] = self.spans;
        let owner = self.owner;
        // SAFETY: this row owns the selected Array and ends all field loans.
        let (stored, keep) = unsafe { owner.batch.into_parts() };
        Rejected::new(take(stored, keep, span), error)
    }
}

impl<'a, 's, 'arena, 'region, const N: usize, R: Count>
    From<&'a mut ExactRow<'s, 'arena, 'region, N, 1, 1>> for Tail<'a, 's, 'region, R>
{
    /// Borrows the original tail after the first field.
    fn from(row: &'a mut ExactRow<'s, 'arena, 'region, N, 1, 1>) -> Self {
        const { assert!(N > 0 && R::LEN == N - 1) };
        let [next] = row.after;
        let [selected] = &mut row.spans;
        // SAFETY: the owner keeps this original Array alive throughout both loans.
        let source = unsafe { row.owner.batch.array.assume_init().as_ref() };
        Self {
            source,
            selected,
            next,
            remaining: marker::PhantomData,
        }
    }
}

impl<'a, 's, 'd, R> Tail<'a, 's, 'd, (R,)> {
    pub fn next(mut self) -> (&'a [u8], Tail<'a, 's, 'd, R>) {
        let [span] = self.source.nodes.bulks::<1>(&mut self.next);
        *self.selected = span;
        let value = self.source.slice(span);
        (
            value,
            Tail {
                source: self.source,
                selected: self.selected,
                next: self.next,
                remaining: marker::PhantomData,
            },
        )
    }
}

impl<'a> Tail<'a, '_, '_, ((),)> {
    pub fn last(mut self) -> &'a [u8] {
        let [span] = self.source.nodes.bulks::<1>(&mut self.next);
        *self.selected = span;
        self.source.slice(span)
    }
}

fn failure<'arena, 'region, E, D, const W: usize>(
    stored: Array<'_, 'region>,
    keep: retain::Held<'arena, 'region>,
    mut spans: [parser::Span; W],
    error: bulks::Select<E, D, W>,
) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
    match error.0 {
        bulks::Selection::Value { index, error } => pair::VisitError::Value {
            value: take(stored, keep, *index.get_mut(&mut spans)),
            error,
        },
        bulks::Selection::Domain(error) => {
            drop(keep);
            drop(stored);
            pair::VisitError::Domain(error)
        }
    }
}

impl<'p, 's, 'arena, 'region> Row<'p, 's, 'arena, 'region, 2> {
    pub fn reject<E>(self, error: E) -> pair::Rejected<'arena, 'region, E> {
        let index = self.index();
        rejected(self.owner, self.spans, index, error)
    }

    pub fn remember<E>(self, error: E) -> Remembered<'p, 's, 'arena, 'region, E> {
        let index = self.index();
        Remembered {
            owner: self.owner,
            cursor: self.cursor,
            spans: self.spans,
            index,
            error,
        }
    }
}

impl<'p, 's, 'arena, 'region, E> Remembered<'p, 's, 'arena, 'region, E> {
    pub fn following(&mut self) -> Option<PendingRow<'_, 'p, 's, 'arena, 'region, E>> {
        let next = self.cursor.pop()?;
        // SAFETY: this following row still borrows the same original Node.
        let spans = unsafe { self.owner.batch.array.assume_init().as_ref() }
            .nodes
            .bulks::<2>(next);
        Some(PendingRow {
            pending: self,
            spans,
        })
    }

    pub fn reject(self) -> pair::Rejected<'arena, 'region, E> {
        rejected(self.owner, self.spans, self.index, self.error)
    }
}

impl<E> PendingRow<'_, '_, '_, '_, '_, E> {
    pub fn values(&self) -> [&[u8]; 2] {
        values(
            &unsafe { self.pending.owner.batch.array.assume_init().as_ref() }.frame,
            self.spans,
        )
    }

    pub fn select(self, error: E) {
        self.pending.spans = self.spans;
        self.pending.index =
            self.pending.owner.len() - self.pending.cursor.remaining() as usize - 1;
        self.pending.error = error;
    }
}

fn rejected<'arena, 'region, E>(
    owner: slot::Occupied<'_, Groups<'_, 'arena, 'region, 2>>,
    spans: [parser::Span; 2],
    index: usize,
    error: E,
) -> pair::Rejected<'arena, 'region, E> {
    let owner = owner.into_inner();
    // SAFETY: both selected spans belong to this sole initialized Array field.
    let (Array { frame, nodes, .. }, keep) = unsafe { owner.batch.into_parts() };
    let rejected = pair::Rejected {
        frame: (Selected { frame, spans }, keep.into_parts().0),
        index,
        error,
    };
    drop(nodes);
    rejected
}
