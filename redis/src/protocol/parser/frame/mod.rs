use crate::protocol;
use crate::protocol::parser::{self, storage};
use crate::value::source;
use cartel_core::reply::usage;
use dope::{
    core::io::transfer,
    manifold::client::session::{codec, response},
};
use o3::buffer::write::consume::scope as consume;
use o3::buffer::{self, bytes::scope, hold, hold::scope::Deferred, resident};
use o3::mem::Rejected;
use std::{marker, num};

mod raw;
mod scopes;
pub(crate) use scopes::{Nodes, Owner, Selected, Selection};

pub(crate) type End<'id> = consume::End<'id, { transfer::MAX_BYTES as u32 }>;

pub(crate) enum Refusal<'id> {
    Source(consume::Error),
    Invalid(End<'id>, protocol::Failure),
    Retain(End<'id>, hold::Error),
}

fn complete<
    'id,
    'input,
    'd: 'input,
    's,
    'g,
    S: buffer::Cursor + hold::raw::Retain<'d> + 'input,
    A,
    T,
>(
    state: &mut parser::Parser<'s, 'g>,
    parsed: Result<storage::Finished<'s, 'g>, protocol::Failure>,
    prefix: Result<(Deferred<'input, 'd, S>, End<'id>), consume::Error>,
    keep: hold::Policy,
    target: A,
    frame: impl FnOnce(A, End<'id>, Stored<'s, 'd>, storage::Lane<'s, 'g>) -> T,
    refuse: impl FnOnce(A, Refusal<'id>) -> T,
) -> T {
    let (prefix, end) = match prefix {
        Ok(prefix) => prefix,
        Err(error) => {
            drop(parsed);
            state.reset();
            return refuse(target, Refusal::Source(error));
        }
    };
    let storage::Finished { nodes, lane } = match parsed {
        Ok(finished) => finished,
        Err(error) => {
            state.reset();
            return refuse(target, Refusal::Invalid(end, error));
        }
    };
    match prefix.bind(keep).try_into() {
        Ok(bytes) => frame(
            target,
            end,
            Stored {
                frame: bytes,
                nodes,
                storage: marker::PhantomData,
            },
            lane,
        ),
        Err(error) => {
            drop(nodes);
            drop(lane);
            refuse(target, Refusal::Retain(end, error))
        }
    }
}

impl<'s, 'g> protocol::Codec<'s, 'g> {
    pub(crate) fn receive<'d, S, T, A>(
        &self,
        source: &mut S,
        state: &mut parser::Parser<'s, 'g>,
        budget: &resident::Budget<'d>,
        limit: codec::staging::Limit,
        target: A,
        frame: impl for<'id> FnOnce(
            A,
            End<'id>,
            Stored<'s, 'd>,
            storage::Lane<'s, 'g>,
        ) -> Result<codec::Parse<'id, T>, T>,
        refuse: impl for<'id> FnOnce(A, Refusal<'id>) -> Result<codec::Parse<'id, T>, T>,
    ) -> codec::Step<T>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
        T: response::Outcome,
    {
        codec::Input::commit(source, budget, limit, |input| {
            match state.scan(input.as_slice(), self.frame, self.values) {
                parser::Scan::Pending => Ok(input
                    .need_more(None)
                    .map_or(codec::Parse::CapacityExhausted, codec::Parse::More)),
                parser::Scan::Blocked => Ok(codec::Parse::Blocked),
                parser::Scan::RetainCapacity => Ok(codec::Parse::CapacityExhausted),
                parser::Scan::End(count, parsed) => complete(
                    state,
                    parsed,
                    input.try_prefix(0, count),
                    cartel_core::memory::RETENTION,
                    target,
                    frame,
                    refuse,
                ),
            }
        })
    }

    pub fn decoder<S>(&self, source: S) -> Decoder<'s, 'g, S> {
        Decoder {
            source,
            state: parser::Parser::new(self.store),
            frame: self.frame,
            values: self.values,
        }
    }
}

/// One incremental RESP input. Appends preserve the previously scanned prefix.
pub struct Decoder<'s, 'g, S> {
    source: S,
    state: parser::Parser<'s, 'g>,
    frame: parser::limit::Bound<parser::limit::Frame>,
    values: parser::limit::Bound<parser::limit::Value>,
}

impl<'s, 'g, S> Decoder<'s, 'g, S> {
    pub fn source(&self) -> &S {
        &self.source
    }

    pub fn append(&mut self, bytes: &[u8]) -> Result<(), S::Error>
    where
        S: buffer::raw::Source + buffer::write::Sink,
    {
        self.source.write_slice(bytes)
    }

    pub fn finish(&mut self) -> Option<protocol::Failure>
    where
        S: AsRef<[u8]>,
    {
        self.state.eof(self.source.as_ref().len(), self.frame)
    }

    pub fn read<'d>(
        &mut self,
        budget: &resident::Budget<'d>,
        keep: hold::Policy,
    ) -> Result<protocol::Decoded<'s, 'd, 'g>, consume::Error>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        use protocol::Decoded;
        hold::scope::Input::consume(&mut self.source, budget, |input| {
            match self.state.scan(input.as_slice(), self.frame, self.values) {
                parser::Scan::Pending => (None, Ok(Decoded::More)),
                parser::Scan::Blocked => (None, Ok(Decoded::Blocked)),
                parser::Scan::RetainCapacity => (None, Ok(Decoded::Capacity)),
                parser::Scan::End(count, parsed) => complete(
                    &mut self.state,
                    parsed,
                    input.try_prefix(0, count),
                    keep,
                    (),
                    |(), end, frame, lane| (Some(end), Ok(Decoded::Frame(frame, lane))),
                    |(), error| match error {
                        Refusal::Source(error) => (None, Err(error)),
                        Refusal::Invalid(end, error) => (Some(end), Ok(Decoded::Rejected(error))),
                        Refusal::Retain(end, error) => (Some(end), Ok(Decoded::Retain(error))),
                    },
                ),
            }
        })
    }
}

pub struct Stored<'a, 'd, N = storage::Tape<'a>> {
    frame: resident::Shared<'d>,
    nodes: N,
    storage: marker::PhantomData<&'a ()>,
}

impl<'a, 'd, N> Stored<'a, 'd, N> {
    pub fn as_slice(&self) -> &[u8] {
        self.frame.as_slice()
    }

    pub(crate) fn with<T>(
        self,
        run: impl for<'id> FnOnce(Owner<'id, 'd>, Nodes<'id, 'a, N>) -> T,
    ) -> T {
        scope::Owner::with(self.frame, |owner| {
            run(Owner { owner }, Nodes::new(self.nodes))
        })
    }
}

impl<'s, 'd, K> Stored<'s, 'd, storage::Region<'s, K>> {
    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn iter(&self) -> Iter<'_, 's, 'd, K> {
        Iter {
            source: self,
            cursor: self.nodes.cursor(),
        }
    }
}

impl<'s, 'd> Stored<'s, 'd, storage::Region<'s, storage::Bulk<1>>> {
    pub(crate) fn try_chunks<const N: usize>(
        self,
    ) -> Result<
        Stored<'s, 'd, storage::Region<'s, storage::Bulk<N>>>,
        Rejected<Self, storage::Length>,
    > {
        match self.nodes.try_chunks() {
            Ok(nodes) => Ok(Stored {
                frame: self.frame,
                nodes,
                storage: self.storage,
            }),
            Err(rejected) => Err(rejected.map(|nodes| Stored {
                frame: self.frame,
                nodes,
                storage: self.storage,
            })),
        }
    }

    pub(crate) fn try_exact<const N: usize>(
        self,
    ) -> Result<Stored<'s, 'd, storage::Exact<'s, N>>, Rejected<Self, storage::Length>> {
        match self.nodes.try_exact() {
            Ok(nodes) => Ok(Stored {
                frame: self.frame,
                nodes,
                storage: self.storage,
            }),
            Err(rejected) => Err(rejected.map(|nodes| Stored {
                frame: self.frame,
                nodes,
                storage: self.storage,
            })),
        }
    }
}

impl<'s, 'd, const N: usize> Stored<'s, 'd, storage::Exact<'s, N>> {
    pub(crate) fn array(&self) -> [&[u8]; N] {
        scope::Owner::with(&self.frame, |owner| {
            self.nodes
                .bulks()
                .map(|span| owner.borrow().get(Selection::new(span)).0)
        })
    }

    pub(crate) fn into_bulks(self) -> Stored<'s, 'd, storage::Region<'s, storage::Bulk<1>>> {
        Stored {
            frame: self.frame,
            nodes: self.nodes.into_bulks(),
            storage: self.storage,
        }
    }
}

pub(crate) struct Iter<'a, 's, 'd, K> {
    source: &'a Stored<'s, 'd, storage::Region<'s, K>>,
    cursor: storage::Cursor<K>,
}

impl<K> Iter<'_, '_, '_, K> {
    pub(crate) fn remaining(&self) -> u32 {
        self.cursor.remaining()
    }
}

impl<'a, const W: usize> Iterator for Iter<'a, '_, '_, storage::Bulk<W>> {
    type Item = [&'a [u8]; W];

    fn next(&mut self) -> Option<Self::Item> {
        let read = self.source.nodes.bulks(self.cursor.batch::<W>()?);
        self.cursor = read.cursor;
        Some(scope::Owner::with(&self.source.frame, |owner| {
            read.value
                .map(|span| owner.borrow().get(Selection::new(span)).0)
        }))
    }
}

impl<'a> Iterator for Iter<'a, '_, '_, storage::Maybe> {
    type Item = Option<&'a [u8]>;

    fn next(&mut self) -> Option<Self::Item> {
        let read = self.source.nodes.optionals(self.cursor.batch::<1>()?);
        self.cursor = read.cursor;
        let [span] = read.value;
        Some(scope::Owner::with(&self.source.frame, |owner| {
            span.map(|span| owner.borrow().get(Selection::new(span)).0)
        }))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize;
        (len, Some(len))
    }
}

impl ExactSizeIterator for Iter<'_, '_, '_, storage::Maybe> {}

impl<'a> Iterator for Iter<'a, '_, '_, storage::Scored> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        let read = self.source.nodes.scored(self.cursor.batch::<2>()?);
        self.cursor = read.cursor;
        Some(scope::Owner::with(&self.source.frame, |owner| {
            (
                owner.borrow().get(Selection::new(read.value.0)).0,
                read.value.1,
            )
        }))
    }
}

impl Stored<'_, '_, storage::Region<'_, storage::Maybe>> {
    pub(crate) fn try_array<const N: usize>(&self) -> Result<[Option<&[u8]>; N], storage::Length> {
        let batch = self
            .nodes
            .cursor()
            .batch_exact()
            .map_err(|actual| storage::Length { width: N, actual })?;
        let read = self.nodes.optionals(batch);
        Ok(scope::Owner::with(&self.frame, |owner| {
            read.value
                .map(|span| span.map(|span| owner.borrow().get(Selection::new(span)).0))
        }))
    }
}

impl<'a, 'd> Stored<'a, 'd> {
    pub fn value_count(&self) -> num::NonZero<u32> {
        self.nodes.len()
    }

    pub fn reader(&self) -> parser::Reader<'_, 'a> {
        Reader {
            frame: self.frame.as_slice(),
            nodes: &self.nodes,
            cursor: self.nodes.cursor(),
        }
    }
}

/// An allocation-free cursor over one retained RESP frame and parser tape.
pub struct Reader<'a, 'b> {
    frame: &'a [u8],
    nodes: &'a storage::Tape<'b>,
    cursor: storage::Cursor,
}

impl source::Sealed for Reader<'_, '_> {}

impl<'a> source::Reader<'a> for Reader<'a, '_> {
    fn next_event(&mut self) -> Option<crate::value::Event<'a>> {
        let read = self.nodes.event(self.cursor)?;
        self.cursor = read.cursor;
        Some(scope::Owner::with(self.frame, |owner| {
            let view = owner.borrow();
            match read.value {
                parser::Kind::Nil => crate::value::Event::Nil,
                parser::Kind::Ok => crate::value::Event::Ok,
                parser::Kind::Status(span) => {
                    crate::value::Event::Status(view.get(Selection::new(span)).0)
                }
                parser::Kind::Error(span) => {
                    crate::value::Event::Error(view.get(Selection::new(span)).0)
                }
                parser::Kind::Integer(value) => crate::value::Event::Integer(value),
                parser::Kind::Bulk(span) => {
                    crate::value::Event::Bulk(view.get(Selection::new(span)).0)
                }
                parser::Kind::Array { len } => crate::value::Event::Array { len: len as usize },
            }
        }))
    }

    fn remaining(&self) -> usize {
        self.cursor.remaining() as usize
    }

    fn finish(self) -> Result<(), protocol::Error> {
        match num::NonZero::<u32>::new(self.cursor.remaining()) {
            None => Ok(()),
            Some(left) => Err(protocol::Error::Values { remaining: left }),
        }
    }
}

impl usage::Footprint for Stored<'_, '_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        usage::Usage::new(
            usage::Bytes::new(self.frame.len()),
            usage::Values::new(self.nodes.len().get() as usize),
        )
    }
}

const _: () =
    assert!(std::mem::size_of::<Stored<'static, 'static>>() == 6 * std::mem::size_of::<usize>());
const _: [(); 4 * std::mem::size_of::<usize>()] = [(); std::mem::size_of::<Reader<'_, '_>>()];
