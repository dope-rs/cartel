use crate::{
    protocol::parser::{
        Cursor, Node,
        frame::{
            self, Array, ArrayNode, Iter, Reader, Reply, groups::fault, members, reply::sealed,
        },
        storage,
    },
    value::{self, reply},
};
use std::{convert::Infallible, marker::PhantomData, ptr::NonNull};

mod stream;
pub use stream::Stream;

type Fault<'a> = reply::Failure<Infallible, &'a [u8]>;
pub struct Bulk;
pub struct Text<const OK: bool>;
pub struct Raw;
pub struct Scan<const W: usize = 1, const N: usize = 0>;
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

fn iter<'a, 's, 'd, K>(source: &'a Array<'s, 'd>, cursor: Cursor<K>) -> Iter<'a, 's, 'd, K> {
    Iter {
        source: NonNull::from(source),
        cursor,
        borrow: PhantomData,
    }
}

impl<'a> Field<'_, 'a, '_, '_> {
    fn expected<T: Shape>(self, want: reply::Expectation) -> Fault<'a> {
        if T::Start::STREAM {
            self.reader.skip::<false>(self.node.children());
        }
        fault::Fault::Expected(want, (*self.node).into()).project(self.reader.source)
    }
}

fn group_iter<'a, 's, 'd, T: Shape, const W: usize, K: members::Decode<W, Value = Cursor<K>>>(
    reader: &mut Reader<'a, 's, 'd>,
    node: &Node,
) -> Result<Iter<'a, 's, 'd, K>, Fault<'a>> {
    let cursor =
        decode::<T::Start, (), W, K>(reader, node).map_err(|fault| fault.project(reader.source))?;
    Ok(iter(reader.source, cursor))
}

fn decode<P: Position, Tail: Prepare, const W: usize, K: members::Decode<W>>(
    reader: &mut Reader<'_, '_, '_>,
    node: &Node,
) -> Result<K::Value, fault::Fault> {
    if P::STREAM || Tail::NEEDED {
        members::Members::<true>::decode::<W, K>(reader, node)
    } else {
        members::Members::<false>::decode::<W, K>(reader, node)
    }
}

#[doc(hidden)]
pub struct Input<'a, 's, 'd>(Reader<'a, 's, 'd>);

fn reader<'a, 's, 'd, S: Shape, const PREPARE: bool>(
    source: &'a Array<'s, 'd>,
) -> Input<'a, 's, 'd> {
    let start = if PREPARE {
        S::Prepared::NEEDED
    } else {
        S::Start::STREAM
    };
    Input(if start {
        source.reader()
    } else {
        Reader {
            source,
            cursor: Cursor::empty(),
        }
    })
}

#[doc(hidden)]
pub trait Position: Copy {
    const STREAM: bool;
    fn save(reader: &Input<'_, '_, '_>) -> Self;
    fn resume(self, reader: &mut Input<'_, '_, '_>);
}

#[derive(Clone, Copy)]
pub struct Saved<const N: usize>([Cursor; N]);

impl<const N: usize> Position for Saved<N> {
    const STREAM: bool = N != 0;
    fn save(reader: &Input<'_, '_, '_>) -> Self {
        Self([reader.0.cursor; N])
    }
    fn resume(self, reader: &mut Input<'_, '_, '_>) {
        if let Some(&next) = self.0.first() {
            reader.0.cursor = next;
        }
    }
}

#[doc(hidden)]
pub trait Prepare: Sized {
    const NEEDED: bool;
    fn load<Tail: Prepare>(input: &mut Input<'_, '_, '_>) -> Self;
}

impl Prepare for () {
    const NEEDED: bool = false;
    fn load<Tail: Prepare>(input: &mut Input<'_, '_, '_>) {
        if Tail::NEEDED {
            input.0.skip::<false>(1);
        }
    }
}

impl<H: Prepare, T: Prepare> Prepare for (H, T) {
    const NEEDED: bool = H::NEEDED || T::NEEDED;
    fn load<Tail: Prepare>(input: &mut Input<'_, '_, '_>) -> Self {
        (H::load::<(T, Tail)>(input), T::load::<Tail>(input))
    }
}

#[doc(hidden)]
pub trait Shape {
    type Prepared: Prepare;
    type Start: Position;
    const EMPTY: bool = false;
}
impl Shape for () {
    type Prepared = ();
    type Start = Saved<0>;
    const EMPTY: bool = true;
}
impl<C: Column, T: Shape> Shape for (C, T) {
    type Prepared = (C::Prepared<T>, T::Prepared);
    type Start = C::Start;
}

#[doc(hidden)]
pub trait Column {
    type Start: Position;
    type Prepared<T: Shape>: Prepare;
    type Value<'a, 's: 'a, 'd: 's>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: &mut Input<'a, 's, 'd>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>>;
}

impl<C: Stream> Column for C {
    type Start = Saved<1>;
    type Prepared<T: Shape> = ();
    type Value<'a, 's: 'a, 'd: 's> = C::Value<'a, 's, 'd>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: &mut Input<'a, 's, 'd>,
        _: &(),
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let (actual, reader) = (input.0.source.len(), &mut input.0);
        let node = &reader.node().ok_or(reply::Decode::ArrayLength {
            expected: actual + 1,
            actual,
        })?;
        C::field::<T>(Field { node, reader })
    }
}

pub struct Prepared<K, P> {
    after: P,
    result: Result<Cursor<K>, fault::Fault>,
}
impl<K: members::Decode<2, Value = Cursor<K>>, P: Position> Prepare for Prepared<K, P> {
    const NEEDED: bool = true;
    fn load<Tail: Prepare>(input: &mut Input<'_, '_, '_>) -> Self {
        let node = input.0.node().ok_or(fault::Fault::PairLength(0));
        let result = node.and_then(|node| decode::<P, Tail, 2, K>(&mut input.0, &node));
        Self {
            after: P::save(input),
            result,
        }
    }
}

impl<K: Copy, P: Position> Prepared<K, P> {
    fn cursor<'a>(&self, reader: &mut Input<'a, '_, '_>) -> Result<Cursor<K>, Fault<'a>> {
        self.after.resume(reader);
        match &self.result {
            Ok(cursor) => Ok(*cursor),
            Err(fault) => Err(fault.clone().project(reader.0.source)),
        }
    }
}

impl Column for Scored {
    type Start = Saved<0>;
    type Prepared<T: Shape> = Prepared<frame::Scored, T::Start>;
    type Value<'a, 's: 'a, 'd: 's> = Iter<'a, 's, 'd, frame::Scored>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: &mut Input<'a, 's, 'd>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let cursor = prepared.cursor(input)?;
        Ok(iter(input.0.source, cursor))
    }
}
impl Column for Coordinates {
    type Start = Saved<0>;
    type Prepared<T: Shape> = Prepared<storage::Coordinate, T::Start>;
    type Value<'a, 's: 'a, 'd: 's> = storage::Iter<'a, 's>;
    fn read<'a, 's: 'a, 'd: 's, T: Shape>(
        input: &mut Input<'a, 's, 'd>,
        prepared: &Self::Prepared<T>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let cursor = prepared.cursor(input)?;
        Ok(storage::Iter::borrowed(&input.0.source.nodes, cursor))
    }
}

#[doc(hidden)]
pub struct Projection<'p, 'a, 's, 'd, S: Shape> {
    reader: &'p mut Input<'a, 's, 'd>,
    prepared: &'p S::Prepared,
}
impl<'p, 'a, 's: 'a, 'd: 's, C: Column, T: Shape> Projection<'p, 'a, 's, 'd, (C, T)> {
    pub fn field(
        self,
    ) -> (
        Result<C::Value<'a, 's, 'd>, Fault<'a>>,
        Projection<'p, 'a, 's, 'd, T>,
    ) {
        let value = C::read::<T>(self.reader, &self.prepared.0);
        (
            value,
            Projection {
                reader: self.reader,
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

pub struct Executed<'s, 'app, 'd, S: Shape, F> {
    array: ArrayNode<'s, 'app, 'd>,
    prepared: S::Prepared,
    output: PhantomData<fn() -> F>,
}

impl<'s, 'd: 's, S: Shape, F: Rows<S>> Executed<'s, '_, 'd, S, F> {
    pub fn decode(&self) -> F::Values<'_, 's, 'd> {
        F::read(Projection {
            reader: &mut reader::<S, false>(self.array.get()),
            prepared: &self.prepared,
        })
    }
}

impl<'s, 'app, 'd, S: Shape, F> Executed<'s, 'app, 'd, S, F> {
    pub(super) fn prepare(array: ArrayNode<'s, 'app, 'd>) -> Self {
        let prepared = S::Prepared::load::<()>(&mut reader::<S, true>(array.get()));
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
