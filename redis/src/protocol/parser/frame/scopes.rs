use crate::client;
use crate::protocol::parser::{self, frame::Stored, storage};
use crate::value::{self, list, list::bulks, list::pair, reply};
use cartel_core::reply::retain;
use o3::buffer::{bytes::scope, resident};
use o3::mem::{rc, slot};
use std::{marker, mem, ops::ControlFlow};

type Brand<'id> = marker::PhantomData<fn(&'id mut ()) -> &'id mut ()>;

/// A selection from the exact immutable frame paired with its parser tape.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Selection<'id> {
    pub(super) span: parser::Span,
    brand: Brand<'id>,
}

impl<'id> Selection<'id> {
    pub(super) fn new(span: parser::Span) -> Self {
        Self {
            span,
            brand: marker::PhantomData,
        }
    }
}

pub(crate) struct Owner<'id, 'd> {
    pub(super) owner: scope::Owner<'id, resident::Shared<'d>>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Cursor<'id> {
    cursor: storage::Cursor,
    brand: Brand<'id>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Batch<'id, const N: usize> {
    batch: storage::Batch<N>,
    brand: Brand<'id>,
}

pub(crate) struct Read<'id, T> {
    pub(crate) value: T,
    pub(crate) cursor: Cursor<'id>,
}

pub(crate) struct Array<'id, K = storage::Raw> {
    array: storage::Array<K>,
    brand: Brand<'id>,
}

impl<'id> Cursor<'id> {
    fn new(cursor: storage::Cursor) -> Self {
        Self {
            cursor,
            brand: marker::PhantomData,
        }
    }

    pub(crate) fn batch<const N: usize>(self) -> Option<Batch<'id, N>> {
        Some(Batch {
            batch: self.cursor.batch()?,
            brand: self.brand,
        })
    }
}

impl<'id> Array<'id> {
    pub(crate) fn exact<const N: usize>(self) -> Result<Batch<'id, N>, storage::Length> {
        Ok(Batch {
            batch: self.array.exact()?,
            brand: self.brand,
        })
    }
}

impl<'id, 'd> Owner<'id, 'd> {
    pub(crate) fn project(self, selected: Selection<'id>) -> resident::Shared<'d> {
        let range = self.owner.view().get(selected).1;
        self.owner.project(range)
    }

    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            owner: self.owner.try_clone()?,
        })
    }
}

pub(crate) struct Selected<'d, const N: usize> {
    frame: resident::Shared<'d>,
    spans: [parser::Span; N],
}

impl<const N: usize> Selected<'_, N> {
    pub(crate) fn values(&self) -> [&[u8]; N] {
        values(&self.frame, self.spans)
    }
}

fn values<'a, const W: usize>(
    frame: &'a resident::Shared<'_>,
    spans: [parser::Span; W],
) -> [&'a [u8]; W] {
    scope::Owner::with(frame, |owner| {
        spans.map(|span| owner.borrow().get(Selection::new(span)).0)
    })
}

/// The current row and destruction authority for its unchanged reply.
pub struct Row<'p, 's, 'arena, 'region, const W: usize> {
    owner: slot::Occupied<'p, bulks::Groups<'s, 'arena, 'region, W>>,
    cursor: storage::Cursor<storage::Bulk<W>>,
    spans: [parser::Span; W],
}

impl<'s, 'arena, 'region, const W: usize> bulks::Groups<'s, 'arena, 'region, W> {
    pub fn into_bulks(self) -> bulks::Groups<'s, 'arena, 'region, 1> {
        let (stored, keep) = self.0.into_parts();
        bulks::Groups(retain::Retained::new(stored.into_bulks(), keep))
    }

    pub fn first<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ControlFlow<slot::Occupied<'p, Self>, Row<'p, 's, 'arena, 'region, W>> {
        let cursor = self.0.value().nodes.cursor();
        Row::next(slot::Vacant::new(place).insert(self), cursor)
    }
}

impl<'p, 's, 'arena, 'region, const W: usize> Row<'p, 's, 'arena, 'region, W> {
    fn next(
        owner: slot::Occupied<'p, bulks::Groups<'s, 'arena, 'region, W>>,
        cursor: storage::Cursor<storage::Bulk<W>>,
    ) -> ControlFlow<slot::Occupied<'p, bulks::Groups<'s, 'arena, 'region, W>>, Self> {
        match cursor.batch::<W>() {
            Some(batch) => {
                let read = owner.0.value().nodes.bulks(batch);
                ControlFlow::Continue(Self {
                    owner,
                    cursor: read.cursor,
                    spans: read.value,
                })
            }
            None => ControlFlow::Break(owner),
        }
    }

    pub fn values(&self) -> [&[u8]; W] {
        values(&self.owner.0.value().frame, self.spans)
    }

    pub fn index(&self) -> usize {
        self.owner.len() - self.cursor.remaining() as usize / W - 1
    }

    pub fn advance(
        self,
    ) -> ControlFlow<slot::Occupied<'p, bulks::Groups<'s, 'arena, 'region, W>>, Self> {
        Self::next(self.owner, self.cursor)
    }

    pub fn take<const I: usize, E>(
        self,
        error: E,
    ) -> bulks::Rejected<value::Bytes<'arena, 'region>, E> {
        let mut spans = self.spans;
        let span = *o3::depot::array::Vacancy::<W>::at::<I>().get_mut(&mut spans);
        let (stored, keep) = self.owner.into_inner().0.into_parts();
        bulks::Rejected {
            value: take(stored, keep, span),
            error,
        }
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, W>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let (stored, keep) = self.owner.into_inner().0.into_parts();
        failure(stored, keep, self.spans, error)
    }
}

/// One exact batch; no cursor or EOF state is retained.
pub struct ExactRow<'p, 's, 'arena, 'region, const N: usize> {
    owner: slot::Occupied<'p, bulks::Exact<'s, 'arena, 'region, N>>,
    spans: [parser::Span; N],
}

impl<'s, 'arena, 'region, const N: usize> bulks::Exact<'s, 'arena, 'region, N> {
    pub fn into_bulks(self) -> bulks::Groups<'s, 'arena, 'region, 1> {
        let (stored, keep) = self.0.into_parts();
        bulks::Groups(retain::Retained::new(stored.into_bulks(), keep))
    }

    pub fn row<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ExactRow<'p, 's, 'arena, 'region, N> {
        let spans = self.0.value().nodes.bulks();
        ExactRow {
            owner: slot::Vacant::new(place).insert(self),
            spans,
        }
    }
}

impl<'p, 's, 'arena, 'region, const N: usize> ExactRow<'p, 's, 'arena, 'region, N> {
    pub fn values(&self) -> [&[u8]; N] {
        values(&self.owner.0.value().frame, self.spans)
    }

    pub fn into_inner(self) -> bulks::Exact<'s, 'arena, 'region, N> {
        self.owner.into_inner()
    }

    pub fn fail<E, D>(
        self,
        error: bulks::Select<E, D, N>,
    ) -> pair::VisitError<value::Bytes<'arena, 'region>, E, D> {
        let (stored, keep) = self.owner.into_inner().0.into_parts();
        failure(stored, keep, self.spans, error)
    }
}

fn take<'arena, 'region, N>(
    stored: Stored<'_, 'region, N>,
    keep: retain::Held<'arena, 'region>,
    span: parser::Span,
) -> value::Bytes<'arena, 'region> {
    let Stored { frame, nodes, .. } = stored;
    let frame = scope::Owner::with(frame, |owner| {
        let range = owner.view().get(Selection::new(span)).1;
        owner.project(range)
    });
    let value = value::Bytes::new(frame, keep.into_parts().0);
    drop(nodes);
    value
}

fn failure<'arena, 'region, N, E, D, const W: usize>(
    stored: Stored<'_, 'region, N>,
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

/// A prior pair retained only after an actual application failure.
pub struct Pending<'p, 's, 'arena, 'region, E> {
    owner: slot::Occupied<'p, bulks::Groups<'s, 'arena, 'region, 2>>,
    cursor: storage::Cursor<storage::Bulk<2>>,
    spans: [parser::Span; 2],
    index: usize,
    error: E,
}

impl<'p, 's, 'arena, 'region> Row<'p, 's, 'arena, 'region, 2> {
    pub fn reject<E>(self, error: E) -> pair::Rejected<'arena, 'region, E> {
        let index = self.index();
        reject(self.owner, self.spans, index, error)
    }

    pub fn remember<E>(self, error: E) -> Pending<'p, 's, 'arena, 'region, E> {
        let index = self.index();
        Pending {
            owner: self.owner,
            cursor: self.cursor,
            spans: self.spans,
            index,
            error,
        }
    }
}

pub struct PendingRow<'a, 'p, 's, 'arena, 'region, E> {
    pending: &'a mut Pending<'p, 's, 'arena, 'region, E>,
    spans: [parser::Span; 2],
}

impl<'p, 's, 'arena, 'region, E> Pending<'p, 's, 'arena, 'region, E> {
    pub fn following(&mut self) -> Option<PendingRow<'_, 'p, 's, 'arena, 'region, E>> {
        let batch = self.cursor.batch::<2>()?;
        let read = self.owner.0.value().nodes.bulks(batch);
        self.cursor = read.cursor;
        Some(PendingRow {
            pending: self,
            spans: read.value,
        })
    }

    pub fn reject(self) -> pair::Rejected<'arena, 'region, E> {
        reject(self.owner, self.spans, self.index, self.error)
    }
}

impl<E> PendingRow<'_, '_, '_, '_, '_, E> {
    pub fn values(&self) -> [&[u8]; 2] {
        values(&self.pending.owner.0.value().frame, self.spans)
    }

    pub fn select(self, error: E) {
        self.pending.spans = self.spans;
        self.pending.index =
            self.pending.owner.len() - self.pending.cursor.remaining() as usize / 2 - 1;
        self.pending.error = error;
    }
}

fn reject<'arena, 'region, E>(
    owner: slot::Occupied<'_, bulks::Groups<'_, 'arena, 'region, 2>>,
    spans: [parser::Span; 2],
    index: usize,
    error: E,
) -> pair::Rejected<'arena, 'region, E> {
    let (stored, keep) = owner.into_inner().0.into_parts();
    let Stored { frame, nodes, .. } = stored;
    let rejected = pair::Rejected {
        frame: (Selected { frame, spans }, keep.into_parts().0),
        index,
        error,
    };
    drop(nodes);
    rejected
}

impl<'d> Stored<'_, 'd> {
    pub(crate) fn into_frame(self) -> resident::Shared<'d> {
        self.frame
    }
}

pub struct Wire<'id, S, const ID: u8> {
    source: S,
    token: scope::Owner<'id, ()>,
}

impl<'id, S, const ID: u8> Wire<'id, S, ID> {
    pub(crate) fn new(source: S, token: scope::Owner<'id, ()>) -> Self {
        Self { source, token }
    }
}

impl<'id, 's, 'arena, 'region: 'arena, S, const ID: u8> Wire<'id, S, ID>
where
    S: std::ops::Deref<Target = retain::Retained<'arena, 'region, Stored<'s, 'region>>>
        + Into<value::Reply<'s, 'arena, 'region, ID>>,
{
    pub(crate) fn stored<'a>(&'a self) -> &'a Stored<'s, 'region>
    where
        's: 'a,
        'arena: 'a,
    {
        self.source.value()
    }

    pub(crate) fn slice<'a>(&'a self, span: Selection<'id>) -> &'a [u8]
    where
        's: 'a,
        'arena: 'a,
    {
        let [bytes] = values(&self.stored().frame, [span.span]);
        bytes
    }

    pub(crate) fn into_reply(self) -> value::Reply<'s, 'arena, 'region, ID> {
        self.source.into()
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Owner<'id, 'region>,
        storage::Tape<'s>,
        retain::Held<'arena, 'region>,
    ) {
        let (stored, keep) = self.source.into().into_parts();
        (
            Owner {
                owner: self.token.bind(stored.frame),
            },
            stored.nodes,
            keep,
        )
    }

    pub(crate) fn finish<T>(
        self,
        value: Result<T, value::reply::Fault<'id>>,
    ) -> Result<T, crate::client::ReplyError<'arena, 'region, ID>> {
        match value {
            Ok(value) => {
                drop(self);
                Ok(value)
            }
            Err(error) => Err(self.failure(error)),
        }
    }

    pub(crate) fn failure(
        self,
        error: value::reply::Fault<'id>,
    ) -> crate::client::ReplyError<'arena, 'region, ID> {
        let (frame, nodes, keep) = self.into_parts();
        let failure = error.into_reply(frame, keep);
        drop(nodes);
        failure
    }

    pub(crate) fn reject(
        self,
        error: value::reply::Fault<'id>,
    ) -> crate::client::ReplyError<'arena, 'region, ID> {
        let (frame, nodes, keep) = self.into_parts();
        drop(nodes);
        error.into_reply(frame, keep)
    }

    pub(crate) fn release(self) {
        let (stored, keep) = self.source.into().into_parts();
        drop(stored.nodes);
        drop(stored.frame);
        drop(keep);
    }

    pub(crate) fn project(self, span: Selection<'id>) -> value::Bytes<'arena, 'region> {
        let (frame, nodes, keep) = self.into_parts();
        let (bytes, _) = keep.into_parts();
        let value = value::Bytes::new(frame.project(span), bytes);
        drop(nodes);
        value
    }
    pub(crate) fn root(&self) -> Batch<'id, 1> {
        Batch {
            batch: self.stored().nodes.root(),
            brand: marker::PhantomData,
        }
    }

    pub(crate) fn cursor(&self) -> Cursor<'id> {
        Cursor::new(self.stored().nodes.cursor())
    }

    pub(crate) fn next(
        &self,
        batch: Batch<'id, 1>,
    ) -> Result<Read<'id, parser::Value<Selection<'id>>>, Selection<'id>> {
        let read = self
            .stored()
            .nodes
            .take(batch.batch)
            .map_err(Selection::new)?;
        Ok(Read {
            value: read.value.map(Selection::new),
            cursor: Cursor::new(read.cursor),
        })
    }

    pub(crate) fn pair(
        &self,
        batch: Batch<'id, 2>,
    ) -> [Result<parser::Value<Selection<'id>>, Selection<'id>>; 2] {
        self.stored().nodes.pair(batch.batch).value.map(|value| {
            value
                .map(|value| value.map(Selection::new))
                .map_err(Selection::new)
        })
    }

    pub(crate) fn array(
        &self,
        batch: Batch<'id, 1>,
    ) -> Result<Array<'id>, storage::Mismatch<Selection<'id>>> {
        Ok(Array {
            array: self.stored().nodes.array(batch.batch).map_err(mismatch)?,
            brand: marker::PhantomData,
        })
    }

    pub(crate) fn scan(
        &self,
        batch: Batch<'id, 2>,
    ) -> (
        Result<parser::Value<Selection<'id>>, Selection<'id>>,
        Result<Array<'id>, storage::Mismatch<Selection<'id>>>,
    ) {
        let (first, second) = self.stored().nodes.scan(batch.batch);
        (
            first
                .map(|value| value.map(Selection::new))
                .map_err(Selection::new),
            second
                .map(|array| Array {
                    array,
                    brand: marker::PhantomData,
                })
                .map_err(mismatch),
        )
    }

    fn into_region<K>(
        self,
        proof: Array<'id, K>,
    ) -> retain::Retained<'arena, 'region, Stored<'s, 'region, storage::Region<'s, K>>> {
        let (Stored { frame, nodes, .. }, keep) = self.source.into().into_parts();
        retain::Retained::new(
            Stored {
                frame,
                nodes: nodes.region(proof.array),
                storage: marker::PhantomData,
            },
            keep,
        )
    }

    fn number_next(
        &self,
        key: parser::Key<parser::Occupied>,
    ) -> Result<parser::Key<parser::Occupied>, reply::Fault<'id>> {
        let pool = self.stored().nodes.pool;
        let node = pool.read(key);
        let value = node
            .try_value()
            .map_err(|span| reply::Fault::Server(Selection::new(span)))?;
        let value = self.number(value.map(Selection::new))?;
        pool.write(key, node.with_float(value));
        Ok(node.next())
    }

    pub(crate) fn bulks<const W: usize>(
        self,
        array: Array<'id>,
    ) -> Result<bulks::Groups<'s, 'arena, 'region, W>, client::ReplyError<'arena, 'region, ID>>
    {
        let () = storage::Batch::<W>::VALID;
        let actual = array.array.len as usize;
        if !actual.is_multiple_of(W) {
            self.release();
            return Err(reply::Decode::ArrayMultiple { width: W, actual }.into());
        }
        let start = storage::Cursor {
            remaining: array.array.len,
            ..array.array.cursor
        };
        let mut cursor = start;
        while let Some(batch) = cursor.batch::<1>() {
            let read = match self.stored().nodes.take(batch) {
                Ok(read) => read,
                Err(span) => return Err(self.reject(reply::Fault::Server(Selection::new(span)))),
            };
            if !matches!(read.value, parser::Value::Bulk(_)) {
                let fault = reply::Fault::expected(
                    reply::Expectation::Bulk,
                    read.value.map(Selection::new),
                );
                return Err(self.reject(fault));
            }
            cursor = read.cursor;
        }
        Ok(bulks::Groups(self.into_region(Array {
            array: storage::Array {
                cursor: start.cast(),
                len: (actual / W) as u32,
            },
            brand: array.brand,
        })))
    }

    pub(crate) fn optional(
        self,
        array: Array<'id>,
    ) -> Result<bulks::Optional<'s, 'arena, 'region>, client::ReplyError<'arena, 'region, ID>> {
        let start = storage::Cursor {
            remaining: array.array.len,
            ..array.array.cursor
        };
        let mut cursor = start;
        while let Some(batch) = cursor.batch::<1>() {
            let read = match self.stored().nodes.take(batch) {
                Ok(read) => read,
                Err(span) => return Err(self.reject(reply::Fault::Server(Selection::new(span)))),
            };
            if !matches!(read.value, parser::Value::Nil | parser::Value::Bulk(_)) {
                let fault = reply::Fault::expected(
                    reply::Expectation::BulkOrNil,
                    read.value.map(Selection::new),
                );
                return Err(self.reject(fault));
            }
            cursor = read.cursor;
        }
        Ok(bulks::Optional(self.into_region(Array {
            array: storage::Array {
                cursor: start.cast(),
                len: array.array.len,
            },
            brand: array.brand,
        })))
    }

    pub(crate) fn scored(
        self,
        array: Array<'id>,
    ) -> Result<pair::ScoredBulks<'s, 'arena, 'region>, client::ReplyError<'arena, 'region, ID>>
    {
        let actual = array.array.len as usize;
        if !actual.is_multiple_of(2) {
            self.release();
            return Err(reply::Decode::ArrayMultiple { width: 2, actual }.into());
        }
        let start = storage::Cursor {
            remaining: array.array.len,
            ..array.array.cursor
        };
        let mut cursor = start;
        while let Some(batch) = cursor.batch::<2>() {
            let member = self.stored().nodes.pool.read(batch.next);
            let value = match member.try_value() {
                Ok(value) => value,
                Err(span) => return Err(self.reject(reply::Fault::Server(Selection::new(span)))),
            };
            if !matches!(value, parser::Value::Bulk(_)) {
                let fault =
                    reply::Fault::expected(reply::Expectation::Bulk, value.map(Selection::new));
                return Err(self.reject(fault));
            }
            let next = match self.number_next(member.next()) {
                Ok(next) => next,
                Err(fault) => return Err(self.reject(fault)),
            };
            cursor = batch.finish(next);
        }
        Ok(pair::ScoredBulks(self.into_region(Array {
            array: storage::Array {
                cursor: start.cast(),
                len: (actual / 2) as u32,
            },
            brand: array.brand,
        })))
    }

    pub(crate) fn coordinates(
        self,
    ) -> Result<
        list::coords::Coordinates<'s, 'arena, 'region>,
        client::ReplyError<'arena, 'region, ID>,
    > {
        let outer = match self.array(self.root()) {
            Ok(outer) => outer,
            Err(error) => {
                let fault = reply::Fault::mismatch(reply::Expectation::Array, error);
                return Err(self.reject(fault));
            }
        };
        let len = outer.array.len;
        let mut cursor = outer.array.cursor;
        for _ in 0..len {
            let member = match self.stored().nodes.take(cursor.children::<1>()) {
                Ok(member) => member,
                Err(span) => return Err(self.reject(reply::Fault::Server(Selection::new(span)))),
            };
            cursor = member.cursor;
            match member.value {
                parser::Value::Nil => continue,
                parser::Value::Array { len: 2 } => {}
                parser::Value::Array { len } => {
                    return Err(self.reject(reply::Fault::ArrayLength {
                        expected: 2,
                        actual: len as usize,
                    }));
                }
                actual => {
                    let fault = reply::Fault::expected(
                        reply::Expectation::ArrayOrNil,
                        actual.map(Selection::new),
                    );
                    return Err(self.reject(fault));
                }
            }
            let batch = cursor.children::<2>();
            let mut next = batch.next;
            for _ in 0..2 {
                next = match self.number_next(next) {
                    Ok(next) => next,
                    Err(fault) => return Err(self.reject(fault)),
                };
            }
            cursor = batch.finish(next);
        }
        let proof = storage::Array {
            cursor: storage::Cursor {
                next: outer.array.cursor.next,
                remaining: len,
                state: marker::PhantomData,
            },
            len,
        };
        let (Stored { frame, nodes, .. }, keep) = self.source.into().into_parts();
        drop(frame);
        Ok(list::coords::Coordinates {
            coordinates: nodes.region(proof),
            _values: keep.into_parts().1,
        })
    }
}

fn mismatch<'id>(error: storage::Mismatch) -> storage::Mismatch<Selection<'id>> {
    match error {
        storage::Mismatch::Server(span) => storage::Mismatch::Server(Selection::new(span)),
        storage::Mismatch::Value(value) => storage::Mismatch::Value(value.map(Selection::new)),
    }
}

const _: () = {
    assert!(mem::size_of::<Selection<'static>>() == 8);
    assert!(mem::size_of::<Cursor<'static>>() == 8);
    assert!(mem::size_of::<Batch<'static, 1>>() == 8);
};
