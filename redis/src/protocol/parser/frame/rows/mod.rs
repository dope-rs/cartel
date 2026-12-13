use crate::{
    protocol::parser::{
        self, Node, Source, Span, Tape, Walk,
        frame::{
            self, Array, Data, Iter, Placed, Reader, Reply, Seat,
            groups::{
                fault::{self, Payload as _},
                members,
            },
            reply::sealed,
        },
        storage::{self, sealed::Tag},
    },
    value::{self, reply},
};
use o3::depot::queue::indexed::fifo;
use std::{convert::Infallible, marker::PhantomData};

mod stream;
pub use stream::Stream;

type Fault<'a> = reply::Failure<Infallible, &'a [u8]>;
pub struct Bulk;
pub struct Text<const OK: bool>;
pub struct Raw;
pub struct Scan;
pub struct Coordinates;
pub struct Scored;

#[doc(hidden)]
pub struct Field<'r, 'a, 's, 'd> {
    node: &'r Node,
    reader: &'r mut Reader<'a, 's, 'd>,
}

#[derive(Clone, Copy)]
pub struct Children<'a, 's, 'd> {
    reader: Reader<'a, 's, 'd>,
    len: usize,
}

struct Nested<'r, 'a, 's, 'd, T>(&'r mut Reader<'a, 's, 'd>, PhantomData<T>);

impl<'a, 's, 'd, T: Shape> Source<&'a [u8], Children<'a, 's, 'd>> for Nested<'_, 'a, 's, 'd, T> {
    fn bytes(self, span: Span) -> &'a [u8] {
        self.0.bytes(span)
    }

    fn group(self, len: u32) -> Children<'a, 's, 'd> {
        let Self(reader, _) = self;
        let mut child = *reader;
        if T::COUNT != 0 {
            reader.skip::<false>(len);
            child.cursor.state -= reader.cursor.state;
        }
        Children {
            reader: child,
            len: len as usize,
        }
    }
}

impl<'a, 's, 'd> Children<'a, 's, 'd> {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn reader(&self) -> Reader<'a, 's, 'd> {
        self.reader
    }
}

impl<'a> Field<'_, 'a, '_, '_> {
    fn expected<T: Shape>(self, want: reply::Expectation) -> Fault<'a> {
        if T::Start::STREAM {
            self.reader.skip::<false>(self.node.children());
        }
        fault::Fault::Expected(want, *self.node).project(*self.reader)
    }
}

fn group_iter<'a, 's: 'a, 'd: 'a, T: Shape, const W: usize, K>(
    reader: &mut Reader<'a, 's, 'd>,
    node: &Node,
) -> Result<Iter<'a, 's, 'd, K>, Fault<'a>>
where
    K: members::Decode<'a, 's, 'd, W, Value = u32>,
{
    let start = *reader;
    let len = decode::<T::Start, (), W, K>(reader.cursor.walk(), node)
        .map_err(|fault| fault.project(start))?;
    Ok(Iter::new(start, len))
}

fn decode<'a, 's: 'a, 'd: 'a, P: Position, Tail: Prepare, const W: usize, K>(
    reader: Walk<'_, 'a, 's, Data<'d>>,
    node: &Node,
) -> Result<K::Value, fault::Fault>
where
    K: members::Decode<'a, 's, 'd, W>,
{
    if P::STREAM || Tail::NEEDED {
        members::Members::<true>::decode::<W, K>(reader, node)
    } else {
        members::Members::<false>::decode::<W, K>(reader, node)
    }
}

#[doc(hidden)]
pub struct Input<'r, 'a, 's, 'd, M> {
    reader: &'r mut Reader<'a, 's, 'd>,
    marks: fifo::raw::Section<'a, 's, Tag, u64, Data<'d>, M>,
    actual: usize,
}

pub struct Load<'r, 'a, 's, 'd, M>(Walk<'r, 'a, 's, Data<'d>, M>);

impl<'a, 's, 'd, M> Input<'_, 'a, 's, 'd, M> {
    fn narrow<N>(
        &mut self,
        marks: fifo::raw::Section<'a, 's, Tag, u64, Data<'d>, N>,
    ) -> Input<'_, 'a, 's, 'd, N> {
        Input {
            reader: self.reader,
            marks,
            actual: self.actual,
        }
    }
}

#[doc(hidden)]
pub trait Position: Copy {
    type Marks: fifo::raw::Layout;
    const STREAM: bool;
    fn save(input: Load<'_, '_, '_, '_, Self::Marks>) -> Self;
    fn resume<'a, 's, 'd>(self, input: Input<'_, 'a, 's, 'd, Self::Marks>) -> Reader<'a, 's, 'd>;
}

#[derive(Clone, Copy)]
pub struct Deferred;

impl Position for Deferred {
    type Marks = fifo::raw::Marks<0>;
    const STREAM: bool = false;
    fn save(_: Load<'_, '_, '_, '_, Self::Marks>) -> Self {
        Self
    }
    fn resume<'a, 's, 'd>(self, input: Input<'_, 'a, 's, 'd, Self::Marks>) -> Reader<'a, 's, 'd> {
        *input.reader
    }
}

impl Position for u32 {
    type Marks = fifo::raw::Marks<1>;
    const STREAM: bool = true;
    fn save(mut input: Load<'_, '_, '_, '_, Self::Marks>) -> Self {
        let state = *input.0.state();
        input.0.save::<0>();
        state
    }
    fn resume<'a, 's, 'd>(self, input: Input<'_, 'a, 's, 'd, Self::Marks>) -> Reader<'a, 's, 'd> {
        Reader {
            cursor: input.marks.resume::<0>().with_state(self),
        }
    }
}

type Reading<'r, 'a, 's, 'd, P> = Input<'r, 'a, 's, 'd, <P as Prepare>::Marks>;

#[doc(hidden)]
pub trait Prepare: Sized {
    type Marks: fifo::raw::Layout;
    const NEEDED: bool;
    fn load<Tail: Prepare>(input: Load<'_, '_, '_, '_, Self::Marks>) -> Self;
}

impl Prepare for () {
    type Marks = fifo::raw::Marks<0>;
    const NEEDED: bool = false;
    fn load<Tail: Prepare>(mut input: Load<'_, '_, '_, '_, Self::Marks>) {
        if Tail::NEEDED {
            parser::skip::<false, _>(input.0.plain(), 1);
        }
    }
}

impl<H: Prepare, T: Prepare> Prepare for (H, T) {
    type Marks = (H::Marks, T::Marks);
    const NEEDED: bool = H::NEEDED || T::NEEDED;
    fn load<Tail: Prepare>(mut input: Load<'_, '_, '_, '_, Self::Marks>) -> Self {
        (
            H::load::<(T, Tail)>(Load(input.0.left())),
            T::load::<Tail>(Load(input.0.right())),
        )
    }
}

#[doc(hidden)]
pub trait Shape {
    type Prepared: Prepare;
    type Start: Position;
    const COUNT: usize;
}
impl Shape for () {
    type Prepared = ();
    type Start = Deferred;
    const COUNT: usize = 0;
}
impl<C: Column, T: Shape> Shape for (C, T) {
    type Prepared = (C::Prepared<T>, T::Prepared);
    type Start = C::Start;
    const COUNT: usize = T::COUNT + 1;
}

#[doc(hidden)]
pub trait Column {
    type Start: Position;
    type Prepared<T: Shape>: Prepare;
    type Value<'a, 's: 'a, 'd: 's>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Reading<'_, 'a, 's, 'd, Self::Prepared<T>>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>>;
}

impl<C: Stream> Column for C {
    type Start = u32;
    type Prepared<T: Shape> = ();
    type Value<'a, 's: 'a, 'd: 's> = C::Value<'a, 's, 'd>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Reading<'_, 'a, 's, 'd, Self::Prepared<T>>,
        _: &(),
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let Input { reader, actual, .. } = input;
        let node = &reader.node().ok_or(reply::Decode::ArrayLength {
            expected: actual + 1,
            actual,
        })?;
        C::field::<T>(Field { node, reader })
    }
}

pub struct Prepared<K, P> {
    after: P,
    result: Result<u32, fault::Fault>,
    kind: PhantomData<K>,
}
impl<K, P: Position> Prepare for Prepared<K, P>
where
    K: for<'a, 's, 'd> members::Decode<'a, 's, 'd, 2, Value = u32>,
{
    type Marks = (fifo::raw::Marks<1>, P::Marks);
    const NEEDED: bool = true;
    fn load<Tail: Prepare>(mut input: Load<'_, '_, '_, '_, Self::Marks>) -> Self {
        let node = parser::pop(&mut input.0.plain()).ok_or(fault::Fault::PairLength(0));
        input.0.left().save::<0>();
        let result = node.and_then(|node| decode::<P, Tail, 2, K>(input.0.plain(), &node));
        Self {
            after: P::save(Load(input.0.right())),
            result,
            kind: PhantomData,
        }
    }
}

impl<K, P: Position> Prepared<K, P> {
    fn cursor<'a, 's, 'd>(
        &self,
        mut input: Input<'_, 'a, 's, 'd, (fifo::raw::Marks<1>, P::Marks)>,
    ) -> Result<Reader<'a, 's, 'd>, Fault<'a>> {
        let (start, after) = input.marks.split();
        *input.reader = self.after.resume(input.narrow(after));
        match &self.result {
            Ok(len) => Ok(Reader {
                cursor: start.resume::<0>().with_state(*len),
            }),
            Err(fault) => Err(fault.clone().project(*input.reader)),
        }
    }
}

impl Column for Scored {
    type Start = Deferred;
    type Prepared<T: Shape> = Prepared<frame::Scored, T::Start>;
    type Value<'a, 's: 'a, 'd: 's> = Iter<'a, 's, 'd, frame::Scored>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Reading<'_, 'a, 's, 'd, Self::Prepared<T>>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let reader = prepared.cursor(input)?;
        Ok(Iter::new(reader, reader.cursor.state))
    }
}
impl Column for Coordinates {
    type Start = Deferred;
    type Prepared<T: Shape> = Prepared<storage::Coordinate, T::Start>;
    type Value<'a, 's: 'a, 'd: 's> = storage::Iter<'a, 's, Data<'d>>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Reading<'_, 'a, 's, 'd, Self::Prepared<T>>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        Ok(storage::Iter::borrowed(prepared.cursor(input)?.cursor))
    }
}

#[doc(hidden)]
pub struct Projection<'p, 'a, 's, 'd, S: Shape> {
    input: Reading<'p, 'a, 's, 'd, S::Prepared>,
    prepared: &'p S::Prepared,
}
impl<'p, 'a, 's: 'a, 'd: 's, C: Column, T: Shape> Projection<'p, 'a, 's, 'd, (C, T)> {
    pub fn field(
        mut self,
    ) -> (
        Result<C::Value<'a, 's, 'd>, Fault<'a>>,
        Projection<'p, 'a, 's, 'd, T>,
    ) {
        let (head, tail) = self.input.marks.split();
        let value = C::read::<T>(self.input.narrow(head), &self.prepared.0);
        (
            value,
            Projection {
                input: Input {
                    reader: self.input.reader,
                    marks: tail,
                    actual: self.input.actual,
                },
                prepared: &self.prepared.1,
            },
        )
    }
}
#[doc(hidden)]
pub trait Rows<S: Shape> {
    type Values<'a, 's: 'a, 'd: 's>;
    fn read<'a, 's: 'a, 'd: 's>(fields: Projection<'_, 'a, 's, 'd, S>) -> Self::Values<'a, 's, 'd>;
}

type Counted<'s, 'app, 'd> = Placed<'s, 'app, 'd, (Tape<'s, Data<'d>>, u32)>;

pub struct Executed<'s, 'app, 'd, S: Shape, F> {
    array: fifo::raw::Archive<Counted<'s, 'app, 'd>, <S::Prepared as Prepare>::Marks>,
    prepared: S::Prepared,
    output: PhantomData<fn() -> F>,
}

impl<'s, 'd: 's, S: Shape, F: Rows<S>> Executed<'s, '_, 'd, S, F> {
    pub fn decode(&self) -> F::Values<'_, 's, 'd> {
        F::read(Projection {
            input: Input {
                reader: &mut Reader {
                    cursor: self.array.cursor().with_state(self.array.owner().get().1),
                },
                marks: self.array.section(),
                actual: S::COUNT,
            },
            prepared: &self.prepared,
        })
    }
}

impl<'s, 'app, 'd, S: Shape, F> Executed<'s, 'app, 'd, S, F> {
    pub(super) fn prepare(array: Array<'s, 'd>, seat: Seat<'s, 'app, 'd>) -> Self {
        let Array { nodes, count, .. } = array;
        let array = fifo::raw::Archive::new(seat.place((nodes, count)));
        let prepared = S::Prepared::load::<()>(Load(array.section().walk(count).borrow()));
        Self {
            array,
            prepared,
            output: PhantomData,
        }
    }
}

pub(crate) struct Ack;
impl<'s, 'app, 'd: 'app, const ID: u8> TryFrom<Reply<'s, 'app, 'd, ID>> for Ack {
    type Error = crate::ReplyFailure<'app, 'd, ID>;
    fn try_from(wire: Reply<'s, 'app, 'd, ID>) -> Result<Self, Self::Error> {
        match wire.value() {
            value::Event::Ok => Ok(Self),
            _ => Err(sealed::actual(wire, reply::Expectation::Status)),
        }
    }
}

pub(crate) fn queue_error<'app, 'd: 'app, const ID: u8>(
    wire: Reply<'_, 'app, 'd, ID>,
) -> crate::ReplyFailure<'app, 'd, ID> {
    sealed::actual(wire, reply::Expectation::Queued)
}
