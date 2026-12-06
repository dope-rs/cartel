use crate::protocol::{
    self,
    parser::{self, Key, Kind, Occupied, Span},
};
use crate::value::{
    self,
    list::{bulks, pair},
    numeric::Numeric as _,
    reply::Expectation,
};
use cartel_core::reply::{retain, usage};
use groups::fault::Fault;
use o3::{
    alloc,
    buffer::{
        resident,
        storage::{AllocError, Shared},
    },
    mem::{Rejected, slot},
};
use reply::sealed::actual;
use std::{marker, mem, num, ops::ControlFlow, ptr::NonNull};

mod groups;
mod iter;
mod members;
mod plan;
pub mod raw;
mod reply;
pub mod rows;
pub(super) mod start;

pub use groups::Groups;
pub use iter::Iter;
pub use plan::Plan;
pub use reply::Reply;

pub struct Response<'s, 'a, 'd, const ID: u8 = 0>(Reply<'s, 'a, 'd, ID>);

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for Response<'s, 'a, 'd, ID> {
    type Error = crate::ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        if matches!(wire.value(), value::Event::Error(_)) {
            return Err(actual(wire, Expectation::Status));
        }
        Ok(Self(wire))
    }
}

impl<'s, 'a, 'd, const ID: u8> Response<'s, 'a, 'd, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'd>> {
        self.0.value()
    }

    pub fn decode<R>(self) -> Result<R, crate::ReplyFailure<'a, 'd, ID>>
    where
        R: TryFrom<Reply<'s, 'a, 'd, ID>>,
        R::Error: Into<crate::ReplyFailure<'a, 'd, ID>>,
    {
        self.0.decode()
    }
}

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
pub struct Maybe;

#[derive(Clone, Copy)]
pub enum Scored<const TEXT: bool = false> {}

pub(crate) struct Selected<'d, const N: usize> {
    frame: Shared<resident::State<'d>>,
    spans: [Span; N],
}

/// One retained bulk batch carrying its exact cardinality.
pub struct Exact<'s, 'arena, 'region, const N: usize> {
    batch: ArrayNode<'s, 'arena, 'region>,
    first: Key<Occupied>,
}

/// The current row and destruction authority for its unchanged reply.
pub struct Row<'p, 's, 'arena, 'region, const W: usize> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
    cursor: parser::Cursor<Bulk<W>>,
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
    row: Row<'p, 's, 'arena, 'region, 2>,
    index: usize,
    error: E,
}

pub struct PendingRow<'a, 'p, 's, 'arena, 'region, E> {
    pending: &'a mut Remembered<'p, 's, 'arena, 'region, E>,
    spans: [Span; 2],
}

type ArrayNode<'s, 'arena, 'd> = raw::Batch<'s, 'arena, 'd, NonNull<Array<'s, 'd>>>;
enum Aggregate<'s, 'arena, 'd, const ID: u8> {
    Array(ArrayNode<'s, 'arena, 'd>),
    Nil(raw::Batch<'s, 'arena, 'd, ()>),
    Other(Reply<'s, 'arena, 'd, ID>),
}
type ReplyNode<'s, 'arena, 'region> = retain::raw::Node<
    'arena,
    'region,
    value::Event<Shared<resident::State<'region>>, Array<'s, 'region>>,
    usage::Counted,
    retain::Held<'arena, 'region>,
>;

pub struct Array<'s, 'd> {
    frame: Shared<resident::State<'d>>,
    nodes: parser::Tape<'s>,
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

/// A borrowed cursor over the validated children of one array.
#[derive(Clone, Copy)]
pub struct Reader<'a, 's, 'd> {
    source: &'a Array<'s, 'd>,
    cursor: parser::Cursor,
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
    spans.map(|span| raw::bytes(frame.as_ref(), span))
}

fn take<'arena, 'region>(
    stored: Array<'_, 'region>,
    keep: retain::Held<'arena, 'region>,
    span: Span,
) -> crate::Bytes<'arena, 'region> {
    let Array { frame, nodes, .. } = stored;
    let value = raw::project(crate::Bytes::new(frame, keep.into_parts().0), span);
    drop(nodes);
    value
}

impl Array<'_, '_> {
    fn slice(&self, span: Span) -> &[u8] {
        raw::bytes(self.frame.as_ref(), span)
    }

    fn optionals<const N: usize>(&self, next: &mut Key<Occupied>) -> [Option<&[u8]>; N] {
        [(); N].map(|()| {
            let node = self.nodes.advance(next);
            if node.is_nil() {
                None
            } else {
                Some(self.slice(Span(node.payload())))
            }
        })
    }

    fn number(&self, value: Kind) -> Result<f64, Fault> {
        match value {
            Kind::Bulk(span) | Kind::Status(span) => {
                f64::parse(self.slice(span)).map_err(|reason| Fault::Float { span, reason })
            }
            Kind::Integer(value) => Ok(value as f64),
            actual => Err(Fault::expected(Expectation::Float, actual)),
        }
    }
}

impl<const N: usize> Selected<'_, N> {
    pub(crate) fn values(&self) -> [&[u8]; N] {
        values(&self.frame, self.spans)
    }
}

impl<const N: usize> Exact<'_, '_, '_, N> {
    pub fn as_array(&self) -> [&[u8]; N] {
        let stored = self.batch.get();
        let mut next = self.first;
        values(&stored.frame, stored.nodes.bulks::<N>(&mut next))
    }
}

impl<'p, 's, 'arena, 'region, const W: usize> Row<'p, 's, 'arena, 'region, W> {
    pub fn values(&self) -> [&[u8]; W] {
        values(&raw::row(self).frame, self.spans)
    }

    pub fn index(&self) -> usize {
        self.owner.len() - self.cursor.remaining() as usize - 1
    }

    pub fn advance(self) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        raw::next_row(self.owner, self.cursor)
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
        let spans = self.spans;
        let (stored, keep) = raw::take_row(self);
        failure(stored, keep, spans, error)
    }
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        self.batch.groups(parser::Cursor {
            next: mem::MaybeUninit::new(self.first),
            remaining: N as u32,
            state: marker::PhantomData,
        })
    }

    pub fn select<const W: usize, const NEXT: usize>(
        self,
    ) -> ExactRow<'s, 'arena, 'region, N, W, NEXT> {
        const {
            assert!(N > 0 && ((W == N && NEXT == 0) || (W == 1 && NEXT == 1)));
        };
        let mut next = self.first;
        let spans = self.batch.get().nodes.bulks::<W>(&mut next);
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
        values(&self.owner.batch.get().frame, self.spans)
    }

    pub fn into_inner(self) -> Exact<'s, 'arena, 'region, N> {
        self.owner
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
        let (stored, keep) = self.owner.batch.into_parts();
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

impl<'arena, 'region, const N: usize> ExactRow<'_, 'arena, 'region, N, 1, 1> {
    pub fn take<E>(self, error: E) -> Rejected<crate::Bytes<'arena, 'region>, E> {
        let [span] = self.spans;
        let (stored, keep) = self.owner.batch.into_parts();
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
        let source = row.owner.batch.get();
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
) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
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
        self.rejected(index, error)
    }

    pub fn remember<E>(self, error: E) -> Remembered<'p, 's, 'arena, 'region, E> {
        let index = self.index();
        Remembered {
            row: self,
            index,
            error,
        }
    }

    fn rejected<E>(self, index: usize, error: E) -> pair::Rejected<'arena, 'region, E> {
        let spans = self.spans;
        let (Array { frame, nodes, .. }, keep) = raw::take_row(self);
        let rejected = pair::Rejected {
            frame: (Selected { frame, spans }, keep.into_parts().0),
            index,
            error,
        };
        drop(nodes);
        rejected
    }
}

impl<'p, 's, 'arena, 'region, E> Remembered<'p, 's, 'arena, 'region, E> {
    pub fn following(&mut self) -> Option<PendingRow<'_, 'p, 's, 'arena, 'region, E>> {
        let mut next = *self.row.cursor.pop()?;
        let spans = raw::row(&self.row).nodes.bulks::<2>(&mut next);
        self.row.cursor.next = mem::MaybeUninit::new(next);
        Some(PendingRow {
            pending: self,
            spans,
        })
    }

    pub fn reject(self) -> pair::Rejected<'arena, 'region, E> {
        self.row.rejected(self.index, self.error)
    }
}

impl<E> PendingRow<'_, '_, '_, '_, '_, E> {
    pub fn values(&self) -> [&[u8]; 2] {
        values(&raw::row(&self.pending.row).frame, self.spans)
    }

    pub fn select(self, error: E) {
        self.pending.row.spans = self.spans;
        self.pending.index = self.pending.row.index();
        self.pending.error = error;
    }
}
