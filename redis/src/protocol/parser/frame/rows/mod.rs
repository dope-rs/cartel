use crate::{
    protocol::parser::{
        Cursor, Kind, Span,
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
pub struct Bulks<const W: usize, const OPTIONAL: bool = false>;
pub struct Text<const OK: bool>;
pub struct Raw;
pub struct Scan;
pub struct Coordinates;
pub struct Scored;

#[doc(hidden)]
pub trait Layout {
    type Item;
}
impl<const W: usize> Layout for Bulks<W> {
    type Item = frame::Bulk<W>;
}
impl Layout for Bulks<1, true> {
    type Item = frame::Maybe;
}

#[doc(hidden)]
pub struct Field<'r, 'a, 's, 'd> {
    event: Kind,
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
        if T::Start::STREAM
            && let Kind::Array(len) = self.event
        {
            skip::<false>(self.reader, len);
        }
        fault::Fault::expected(want, self.event).borrowed(self.reader.source)
    }

    fn members<T: Shape, const W: usize, K: members::Decode<W>>(
        self,
    ) -> Result<K::Value, Fault<'a>> {
        let len = match self.event {
            Kind::Array(len) => len,
            Kind::Nil => 0,
            _ => return Err(self.expected::<T>(reply::Expectation::Array)),
        };
        let source = self.reader.source;
        members::decode::<W, K>(self.reader, len, T::Start::STREAM)
            .map_err(|fault| fault.borrowed(source))
    }
}

fn skip<const ERRORS: bool>(reader: &mut Reader<'_, '_, '_>, mut left: u32) -> Option<(Span, u32)> {
    while left != 0 {
        left -= 1;
        match reader.source.nodes.event(&mut reader.cursor) {
            Some(Kind::Array(len)) => left += len,
            Some(Kind::Error(span)) if ERRORS => return Some((span, left)),
            Some(_) => {}
            None => unreachable!("arity"),
        }
    }
    None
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
    Input(Reader {
        source,
        cursor: if start {
            source.nodes.cursor()
        } else {
            Cursor::empty()
        },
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
            skip::<false>(&mut input.0, 1);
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
        let reader = &mut input.0;
        let Some(event) = reader.source.nodes.event(&mut reader.cursor) else {
            unreachable!("arity")
        };
        C::field::<T>(Field { event, reader })
    }
}

pub struct Prepared<K, P> {
    after: P,
    result: Result<Cursor<K>, fault::Fault>,
}
impl<K: members::Decode<2, Value = Cursor<K>>, P: Position> Prepare for Prepared<K, P> {
    const NEEDED: bool = true;
    fn load<Tail: Prepare>(input: &mut Input<'_, '_, '_>) -> Self {
        let result = match input.0.source.nodes.event(&mut input.0.cursor) {
            Some(Kind::Nil) => Ok(Cursor::empty()),
            Some(Kind::Array(len)) => {
                members::decode::<2, K>(&mut input.0, len, Tail::NEEDED || P::STREAM)
            }
            Some(other) => Err(fault::Fault::expected(reply::Expectation::Array, other)),
            None => unreachable!("arity"),
        };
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
            Err(fault) => Err(fault.borrowed(reader.0.source)),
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

pub(crate) fn finish<'s, 'app, 'd: 'app, S: Shape, F, const ID: u8, const N: usize>(
    wire: Reply<'s, 'app, 'd, ID>,
) -> Result<
    Option<Executed<'s, 'app, 'd, S, F>>,
    reply::Failure<crate::Error<'d, ID>, crate::Bytes<'app, 'd>>,
> {
    match frame::raw::aggregate(wire) {
        frame::Aggregate::Nil(_) => Ok(None),
        frame::Aggregate::Array(array) if array.get().len() == N => {
            let prepared = S::Prepared::load::<()>(&mut reader::<S, true>(array.get()));
            Ok(Some(Executed {
                array,
                prepared,
                output: PhantomData,
            }))
        }
        frame::Aggregate::Array(array) => Err(reply::Decode::ArrayLength {
            expected: N,
            actual: array.get().len(),
        }
        .into()),
        frame::Aggregate::Other(wire) => Err(sealed::actual(wire, reply::Expectation::ArrayOrNil)),
    }
}

pub(crate) struct Ack<const QUEUED: bool>;
impl<'s, 'app, 'd: 'app, const ID: u8, const QUEUED: bool> TryFrom<Reply<'s, 'app, 'd, ID>>
    for Ack<QUEUED>
{
    type Error = reply::Failure<crate::Error<'d, ID>, crate::Bytes<'app, 'd>>;
    fn try_from(wire: Reply<'s, 'app, 'd, ID>) -> Result<Self, Self::Error> {
        match wire.value() {
            value::Event::Ok if !QUEUED => Ok(Self),
            value::Event::Status(v) if QUEUED && v.as_ref() == b"QUEUED" => Ok(Self),
            _ => Err(sealed::actual(
                wire,
                if QUEUED {
                    reply::Expectation::Queued
                } else {
                    reply::Expectation::Status
                },
            )),
        }
    }
}
