use crate::{
    client::{
        self,
        logic::{Pending, init, reply},
    },
    port,
    protocol::{
        self,
        parser::{self, storage},
    },
};
use cartel_core::{frame::Buffer, reply::usage};
use dope::{
    core::{driver::route, io::transfer},
    manifold::client::{
        conn,
        session::{codec, response, turns},
    },
};
use o3::buffer::write::consume::scope as consume;
use o3::buffer::{self, bytes::scope, hold, resident};
use o3::mem::Rejected;
use std::{iter, marker, num};

mod raw;
mod scopes;
pub use scopes::{ExactRow, Pending as SelectedPending, PendingRow, Row, Wire};
pub(crate) use scopes::{Owner, Selected, Selection};

impl<'s, 'g> storage::Finished<'s, 'g> {
    fn retain<'d, S>(
        self,
        selected: &buffer::Input<&mut S, buffer::Prefix<{ transfer::MAX_BYTES as u32 }>>,
        budget: &resident::Budget<'d>,
        keep: hold::Policy,
    ) -> Result<(Stored<'s, 'd>, storage::Lane<'s, 'g>), hold::Error>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let Self { nodes, lane } = self;
        match selected.defer(budget).bind(keep).try_into() {
            Ok(frame) => Ok((
                Stored {
                    frame,
                    nodes,
                    storage: marker::PhantomData,
                },
                lane,
            )),
            Err(cause) => {
                drop(nodes);
                drop(lane);
                Err(cause)
            }
        }
    }
}

impl<'s, 'd, const ID: u8> crate::Port<'s, 'd, ID> {
    pub(crate) fn receive<const EXPECTED: i64, const COUNT: usize, S>(
        &self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        source: &mut S,
        state: &mut parser::Parser<'s, 'd>,
        budget: &resident::Budget<'d>,
        limit: codec::staging::Limit,
        ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) -> codec::Step<response::Delivery<Pending<'s, 'd>>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (count, parsed) = match state.scan(source.as_ref(), self.codec.frame, self.codec.values)
        {
            parser::Scan::Pending => return codec::Step::wait(source, limit, None),
            parser::Scan::Blocked => {
                if let Some(target) = self.routes.target(conn) {
                    match state.builder.wait(conn, target) {
                        Ok(()) => return codec::Step::blocked(),
                        Err(cause) => {
                            self.activity.record_stop(port::Stop::ParserWait(cause));
                        }
                    }
                }
                return codec::Step::capacity_exhausted();
            }
            parser::Scan::RetainCapacity => return codec::Step::capacity_exhausted(),
            parser::Scan::End(count, parsed) => (count, parsed),
        };
        let selected = match buffer::Input::from(source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(selected) => selected,
            Err(cause) => {
                drop(parsed);
                state.reset();
                if reply::accepts_frame(&ctx.close_status()) {
                    self.fail_reply(client::Failure::Input(cause), ctx);
                }
                return codec::Step::rejected(response::Delivery::Committed);
            }
        };
        let finished = match parsed {
            Ok(finished) => finished,
            Err(cause) => {
                state.reset();
                reply::reject(self, cause, ctx);
                return codec::Step::item(selected, response::Delivery::Committed);
            }
        };
        let (frame, lane) = match finished.retain(&selected, budget, cartel_core::memory::RETENTION)
        {
            Ok(retained) => retained,
            Err(cause) => {
                if reply::accepts_frame(&ctx.close_status()) {
                    let cause = match ctx.state.phase() {
                        protocol::Phase::Offline => client::Failure::UnexpectedResponse,
                        _ => client::Failure::ResponseRetention(cause),
                    };
                    self.fail_reply(cause, ctx);
                }
                return codec::Step::item(selected, response::Delivery::Committed);
            }
        };
        if !reply::accepts_frame(&ctx.close_status()) {
            drop(frame);
            drop(lane);
        } else {
            match ctx.state.phase() {
                protocol::Phase::Init(step) => {
                    init::response::<ID, EXPECTED, COUNT>(self, step, frame, ctx);
                    drop(lane);
                }
                protocol::Phase::Offline
                | protocol::Phase::Advance(_)
                | protocol::Phase::Unsolicited => {
                    self.fail_reply(client::Failure::UnexpectedResponse, ctx);
                    drop(frame);
                    drop(lane);
                }
                protocol::Phase::Ready => {
                    if let Some(pending) = self.publish_reply(frame, lane, ctx) {
                        return codec::Step::item(selected, response::Delivery::Prepared(pending));
                    }
                }
            }
        }
        codec::Step::item(selected, response::Delivery::Committed)
    }
}

impl<'s, 'g> protocol::Codec<'s, 'g> {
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

        let (count, parsed) = match self
            .state
            .scan(self.source.as_ref(), self.frame, self.values)
        {
            parser::Scan::Pending => return Ok(Decoded::More),
            parser::Scan::Blocked => return Ok(Decoded::Blocked),
            parser::Scan::RetainCapacity => return Ok(Decoded::Capacity),
            parser::Scan::End(count, parsed) => (count, parsed),
        };
        let selected = match buffer::Input::from(&mut self.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(selected) => selected,
            Err(cause) => {
                drop(parsed);
                self.state.reset();
                return Err(cause);
            }
        };
        let decoded = match parsed {
            Ok(finished) => match finished.retain(&selected, budget, keep) {
                Ok((frame, lane)) => Decoded::Frame(frame, lane),
                Err(cause) => Decoded::Retain(cause),
            },
            Err(cause) => {
                self.state.reset();
                Decoded::Rejected(cause)
            }
        };
        selected.commit();
        Ok(decoded)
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

    fn into_bulks(self) -> Stored<'a, 'd, storage::Region<'a, storage::Bulk<1>>>
    where
        N: storage::Flat<'a>,
    {
        Stored {
            frame: self.frame,
            nodes: self.nodes.into_bulks(),
            storage: self.storage,
        }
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

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining() as usize / W;
        (len, Some(len))
    }
}

impl<const W: usize> ExactSizeIterator for Iter<'_, '_, '_, storage::Bulk<W>> {}
impl<const W: usize> iter::FusedIterator for Iter<'_, '_, '_, storage::Bulk<W>> {}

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

impl<'a> Reader<'a, '_> {
    pub fn next_event(&mut self) -> Option<crate::value::Event<'a>> {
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

    pub fn remaining(&self) -> usize {
        self.cursor.remaining() as usize
    }

    pub fn finish(self) -> Result<(), protocol::Error> {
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
