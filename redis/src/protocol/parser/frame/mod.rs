use crate::protocol::{
    self,
    parser::{self, Node, Source as _, Span, storage::sealed::Tag},
};
use crate::value::{
    self,
    list::{bulks, pair},
    numeric::Numeric as _,
    reply::{Actual, Expectation, Failure, Output},
};
use cartel_core::reply::retain;
use groups::fault::{Fault, Payload};
use o3::{
    alloc,
    base::num::bounded,
    buffer::{
        resident,
        storage::{AllocError, Shared},
    },
    depot::{
        arena::linked,
        queue::{indexed::fifo, pool::fair::credit},
    },
    mem::{Rejected, credit::fair, slot},
};
use std::{marker, mem, num, ops::ControlFlow};

mod groups;
mod iter;
mod plan;
pub mod record;
mod reply;
pub mod rows;
mod scores;
pub mod values;

pub use groups::Groups;
pub use iter::Iter;
pub use plan::Plan;
pub use reply::Reply;
pub use scores::Scores;

pub struct Response<'s, 'a, 'd, const ID: u8 = 0>(Reply<'s, 'a, 'd, ID>);

impl<'s, 'a, 'd, const ID: u8> Response<'s, 'a, 'd, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'd>> {
        self.0.value()
    }

    pub fn decode<R: TryFrom<Reply<'s, 'a, 'd, ID>>>(self) -> Result<R, R::Error> {
        R::try_from(self.0)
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
    Hello,
    Select,
    SetClientName,
    Eval,
}

#[derive(Clone, Copy)]
pub enum Bulk<const W: usize> {}

impl<const W: usize> Bulk<W> {
    const WIDTH: num::NonZero<u32> =
        bounded::raw::NonZeroU32::<1, { u32::MAX }>::fixed::<W>().nonzero();
}

#[derive(Clone, Copy)]
pub struct Maybe;

#[derive(Clone, Copy)]
pub enum Scored {}

impl<const W: usize> record::Read for Bulk<W> {
    type Item<'a> = [&'a [u8]; W];

    fn read<'a>(item: record::Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a> {
        item.0.bulks().map(|span| item.0.bytes(span))
    }
}

impl record::Read for Maybe {
    type Item<'a> = Option<&'a [u8]>;

    fn read<'a>(item: record::Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a> {
        let span = item.0.advance().payload();
        (span != Span::NIL).then(|| item.0.bytes(Span(span)))
    }
}

impl record::Read for Scored {
    type Item<'a> = (&'a [u8], f64);

    fn read<'a>(item: record::Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a> {
        let mut node = item.0.advance();
        if matches!(node.tag(), Tag::Array) {
            node = item.0.advance();
        }
        let score = f64::from_bits(item.0.advance().payload());
        (item.0.bytes(Span(node.payload())), score)
    }
}

pub(crate) struct Selected<'d, const N: usize> {
    frame: Shared<resident::State<'d>>,
    spans: [Span; N],
}

/// One retained bulk batch carrying its exact cardinality.
pub struct Exact<'s, 'arena, 'region, const N: usize> {
    batch: GroupNode<'s, 'arena, 'region>,
}

/// The current row and destruction authority for its unchanged reply.
pub struct Row<'p, 's, 'arena, 'region, const W: usize> {
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>,
    remaining: u32,
    spans: [Span; W],
}

/// One exact owner and its current selected fields.
pub struct ExactRow<'s, 'arena, 'region, const N: usize, const W: usize = N, const NEXT: usize = 0>
{
    owner: Exact<'s, 'arena, 'region, N>,
    spans: [Span; W],
}

pub struct Tail<'a, 's, 'd, R> {
    reader: Reader<'a, 's, 'd>,
    selected: &'a mut Span,
    remaining: marker::PhantomData<fn() -> R>,
}

type Data<'d> = Shared<resident::State<'d>>;
type Entry<'s, 'd> = (crate::Stored<'s, 'd>, fair::Value<fair::Counted>);
type Held<'a, 'd> = credit::Split<'a, 'd, retain::Wake<'d>>;
type Seat<'s, 'a, 'd> = linked::raw::Seat<'a, Entry<'s, 'd>, Held<'a, 'd>>;
type Placed<'s, 'a, 'd, T> = linked::raw::Placed<'a, Entry<'s, 'd>, T, Held<'a, 'd>>;
type Archive<'s, 'd> = fifo::raw::Archive<parser::Tape<'s, Data<'d>>, fifo::raw::Marks<2>>;
type GroupNode<'s, 'a, 'd> = Placed<'s, 'a, 'd, Archive<'s, 'd>>;
type ArrayNode<'s, 'a, 'd> = (Array<'s, 'd>, Seat<'s, 'a, 'd>);
impl Output<Self> for ArrayNode<'_, '_, '_> {
    const EXPECTED: Expectation = Expectation::Array;
}
type ReplyNode<'s, 'a, 'd> =
    credit::Detached<'a, crate::Stored<'s, 'd>, fair::Counted, Held<'a, 'd>>;

pub struct Array<'s, 'd> {
    nodes: parser::Tape<'s, Data<'d>>,
    len: u32,
    count: u32,
}

impl<'s, 'd> Array<'s, 'd> {
    pub fn len(&self) -> usize {
        self.len as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn node_count(&self) -> u32 {
        self.count
    }

    pub fn reader(&self) -> Reader<'_, 's, 'd> {
        Reader {
            cursor: self.nodes.cursor().with_state(self.count),
        }
    }
}

const _: [(); 56] = [(); mem::size_of::<Array<'_, '_>>()];
const _: [(); 2 * mem::size_of::<usize>()] = [(); mem::size_of::<Reader<'_, '_, '_>>()];

/// A borrowed cursor over the validated children of one array.
#[derive(Clone, Copy)]
pub struct Reader<'a, 's, 'd> {
    cursor: parser::Cursor<'a, 's, Data<'d>>,
}

impl<'a> Reader<'a, '_, '_> {
    fn skip<const ERRORS: bool>(&mut self, left: u32) -> Option<(Span, u32)> {
        parser::skip::<ERRORS, _>(self.cursor.walk(), left)
    }

    fn node(&mut self) -> Option<Node> {
        parser::pop(&mut self.cursor.walk())
    }

    fn advance(&mut self) -> Node {
        record::advance(&mut self.cursor)
    }

    fn bulks<const N: usize>(&mut self) -> [Span; N] {
        [(); N].map(|()| Span(self.advance().payload()))
    }

    pub fn next_event(&mut self) -> Option<value::Event<&'a [u8], usize>> {
        Some(self.node()?.event(self.cursor.payload().as_ref()))
    }

    pub fn finish(self) -> Result<(), protocol::Error> {
        match num::NonZero::<u32>::new(self.cursor.state) {
            None => Ok(()),
            Some(left) => Err(protocol::Error::Values { remaining: left }),
        }
    }
}

fn values<'a, const W: usize>(
    frame: &'a Shared<resident::State<'_>>,
    spans: [Span; W],
) -> [&'a [u8]; W] {
    spans.map(|span| frame.as_ref().bytes(span))
}

trait Arity {
    fn arity(&self) -> u32;
}

impl Arity for u32 {
    fn arity(&self) -> u32 {
        *self
    }
}

impl Arity for Array<'_, '_> {
    fn arity(&self) -> u32 {
        self.len
    }
}

fn mismatch<C, B, T>(
    event: value::Event<B, impl Arity>,
    payload: impl Payload<T, B>,
    expected: Expectation,
) -> Failure<C, T> {
    use protocol::Line;
    use value::Event;

    match event {
        Event::Nil => Actual::Nil,
        Event::Ok => Actual::Ok,
        Event::Integer(n) => Actual::Integer(n),
        Event::Boolean(value) => Actual::Boolean(value),
        Event::Double(value) => Actual::Double(value),
        Event::Status(bytes) => Actual::Status(payload.bytes(bytes)),
        Event::Bulk(bytes) => Actual::Bulk(payload.bytes(bytes)),
        Event::Error(bytes) => return Failure::Server(payload.bytes(bytes)),
        Event::BigNumber(bytes) => Actual::BigNumber(payload.bytes(bytes)),
        Event::Verbatim(bytes) => Actual::Verbatim(payload.bytes(bytes)),
        Event::Array(array) => Actual::Array {
            len: array.arity() as usize,
        },
        Event::Map(array) => aggregate(Line::Map, &array),
        Event::Set(array) => aggregate(Line::Set, &array),
        Event::Attribute(array) => aggregate(Line::Attribute, &array),
    }
    .expected(expected)
}

fn aggregate<B>(line: protocol::Line, array: &impl Arity) -> Actual<B> {
    Actual::Aggregate {
        line,
        len: array.arity() as usize,
    }
}

fn take<'arena, 'region>(
    stored: Data<'region>,
    keep: Held<'arena, 'region>,
    span: Span,
) -> crate::Bytes<'arena, 'region> {
    record::project(crate::Bytes::new(stored, keep.bytes), span)
}

fn number(node: Node, frame: &impl AsRef<[u8]>) -> Result<f64, Fault> {
    match node.tag() {
        Tag::Bulk | Tag::Status => {
            let span = Span(node.payload());
            f64::parse(frame.as_ref().bytes(span)).map_err(|reason| Fault::Float { span, reason })
        }
        Tag::Integer => Ok(node.payload() as i64 as f64),
        Tag::Double => Ok(f64::from_bits(node.payload())),
        _ => Err(Fault::Expected(Expectation::Float, node)),
    }
}

impl<const N: usize> Selected<'_, N> {
    pub(crate) fn values(&self) -> [&[u8]; N] {
        values(&self.frame, self.spans)
    }
}

impl<const N: usize> Exact<'_, '_, '_, N> {
    pub fn as_array(&self) -> [&[u8]; N] {
        let mut reader = record::resume::<0>(self.batch.get());
        reader.bulks().map(|span| reader.bytes(span))
    }
}

impl<'p, 's, 'arena, 'region, const W: usize> Row<'p, 's, 'arena, 'region, W> {
    pub fn values(&self) -> [&[u8]; W] {
        values(self.owner.archive().payload(), self.spans)
    }

    pub fn index(&self) -> usize {
        self.owner.len() - self.remaining as usize - 1
    }

    pub fn advance(self) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'region, W>>, Self> {
        record::next_row::<W, 1>(self.owner, self.remaining)
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
        let spans = self.spans;
        let (stored, keep) = record::take_row(self);
        failure(stored, keep, spans, error)
    }
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        Groups::new(self.batch, Bulk::<N>::WIDTH.get())
    }

    pub fn select<const W: usize, const NEXT: usize>(
        self,
    ) -> ExactRow<'s, 'arena, 'region, N, W, NEXT> {
        const { assert!((W == N && NEXT == 0) || (W == 1 && NEXT == 1)) };
        let spans = record::select::<W, 0, NEXT>(self.batch.get());
        ExactRow { owner: self, spans }
    }
}

impl<'s, 'arena, 'region, const N: usize, const W: usize, const NEXT: usize>
    ExactRow<'s, 'arena, 'region, N, W, NEXT>
{
    pub fn values(&self) -> [&[u8]; W] {
        values(self.owner.batch.get().payload(), self.spans)
    }

    pub fn into_inner(self) -> Exact<'s, 'arena, 'region, N> {
        self.owner
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
        let (archive, keep) = self.owner.batch.into_parts();
        failure(archive.into_chain().into_parts().1, keep, self.spans, error)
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
        Rejected::new(self.owner.batch.bytes(span), error)
    }
}

impl<'a, 's, 'arena, 'region, const N: usize, R: Count>
    From<&'a mut ExactRow<'s, 'arena, 'region, N, 1, 1>> for Tail<'a, 's, 'region, R>
{
    /// Borrows the original tail after the first field.
    fn from(row: &'a mut ExactRow<'s, 'arena, 'region, N, 1, 1>) -> Self {
        const { assert!(R::LEN + 1 == N) };
        let [selected] = &mut row.spans;
        Self {
            reader: record::resume::<1>(row.owner.batch.get()),
            selected,
            remaining: marker::PhantomData,
        }
    }
}

impl<'a, 's, 'd, R> Tail<'a, 's, 'd, (R,)> {
    pub fn next(mut self) -> (&'a [u8], Tail<'a, 's, 'd, R>) {
        let [span] = self.reader.bulks();
        *self.selected = span;
        let value = self.reader.bytes(span);
        (
            value,
            Tail {
                reader: self.reader,
                selected: self.selected,
                remaining: marker::PhantomData,
            },
        )
    }
}

impl<'a> Tail<'a, '_, '_, ((),)> {
    pub fn last(self) -> &'a [u8] {
        self.next().0
    }
}

fn failure<'arena, 'region, E, D, const W: usize>(
    stored: Data<'region>,
    keep: Held<'arena, 'region>,
    mut spans: [parser::Span; W],
    error: bulks::Select<E, D, W>,
) -> pair::VisitError<crate::Bytes<'arena, 'region>, E, D> {
    match error.into_result() {
        Ok((index, error)) => pair::VisitError::Value {
            value: take(stored, keep, *index.get_mut(&mut spans)),
            error,
        },
        Err(error) => {
            drop(keep);
            drop(stored);
            pair::VisitError::Domain(error)
        }
    }
}
