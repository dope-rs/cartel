use crate::{
    api::traits,
    port::{
        self, Orders, Publisher, Responses, State,
        ready::{self, queue::Entry},
        requests::{self, Boundary},
        sessions::peers::{Readiness, Status},
    },
    protocol::{self, Reason, encode},
    reply::{Error, server},
};
use cartel_core::{
    Bytes,
    reply::{order, store, usage},
};
use dope::{
    core::driver::schedule::{clock::timer::Alarm, ready::wake::Address},
    manifold::network::conn::egress::{NonEmpty, metadata},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared, write::consume::Stored},
    depot::{arena::pool, queue::links::wait::Watch},
};
use std::{cmp::Ordering, mem::ManuallyDrop, num::NonZero, pin::Pin};

mod batch;
pub mod groups;

pub(crate) use batch::Batch;

pub(crate) enum Kind<'d, const ID: u8> {
    Sync(ManuallyDrop<pool::raw::Peer<State<'d, ID>>>),
    Each(u32),
    EachRequired(u32),
    Required,
    Command,
    Ready,
    Begin,
    Commit,
    Group(u32),
    Last(u32),
}

pub struct Tag<'d, const ID: u8> {
    pub(crate) batch: Batch,
    pub(crate) kind: Kind<'d, ID>,
}

impl<'d, const ID: u8> Tag<'d, ID> {
    pub(crate) fn watch<'q, X: traits::Sync>(
        &mut self,
        index: u32,
        node: Pin<&Watch<'q, Alarm<'d>, Address<'d>>>,
        watches: &'q [Publisher<'d>],
    ) -> Result<(), crate::Error> {
        node.try_watch(&watches[index as usize])
            .map_err(crate::Error::Watch)?;
        self.kind = if matches!(X::BOUNDARY, Boundary::Required) {
            Kind::EachRequired(index)
        } else {
            Kind::Each(index)
        };
        Ok(())
    }

    pub(crate) const fn new(batch: Batch, boundary: Boundary) -> Self {
        Self {
            batch,
            kind: match boundary {
                Boundary::Open => Kind::Command,
                Boundary::Close | Boundary::Group => Kind::Ready,
                Boundary::Required => Kind::Required,
                Boundary::Begin => Kind::Begin,
                Boundary::Commit => Kind::Commit,
            },
        }
    }

    pub(crate) fn current(
        tag: Option<&Self>,
        expected: Batch,
    ) -> Result<Option<&Self>, crate::Error> {
        let Some(tag) = tag else { return Ok(None) };
        match tag.batch.relative_to(expected) {
            Ordering::Greater => Ok(None),
            Ordering::Less => Err(crate::Error::Protocol(Reason::ReadyUnknown)),
            Ordering::Equal => Ok(Some(tag)),
        }
    }

    pub(crate) fn kind(&self) -> &Kind<'d, ID> {
        &self.kind
    }

    pub(super) fn release(self, arena: &Responses<'d, ID>, watches: &[Publisher<'d>]) {
        match self.kind {
            Kind::Sync(edge) => {
                let owner = ManuallyDrop::into_inner(edge).into_unique();
                groups::Collector::release(owner, arena);
            }
            Kind::Each(index) | Kind::EachRequired(index) => {
                if let Some(wake) = watches[index as usize].publish(Alarm::poll_clear) {
                    wake.wake();
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn settle<'d, const ID: u8>(
    mut removed: order::Removed<'_, '_, 'd, Tag<'d, ID>>,
    port: &port::Port<'d, impl port::Instance, ID>,
) -> order::Depth {
    if let Some(tag) = removed.take_tag() {
        tag.release(&port.responses, &port.watches);
    }
    removed.into()
}

type Push<'a, 's, 'd, const ID: u8> = store::Push<
    'a,
    's,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    ReplyFailure<'d>,
    Tag<'d, ID>,
    false,
    1,
    port::Path<ID>,
>;

impl<'d, const ID: u8> Tag<'d, ID> {
    pub(crate) fn complete(
        selected: Push<'_, '_, 'd, ID>,
        port: &port::Port<'d, impl port::Instance, ID>,
    ) -> order::Depth {
        selected
            .complete_tag()
            .map_or(order::Depth::ZERO, |popped| settle(popped, port))
    }

    pub(crate) fn fail<C>(
        selected: Push<'_, '_, 'd, ID>,
        port: &port::Port<'d, impl port::Instance, ID>,
        cause: &C,
    ) -> Option<order::Depth>
    where
        ReplyFailure<'d>: for<'a> From<&'a C>,
    {
        Some(settle(selected.fail(cause)?, port))
    }
}

const _: [(); size_of::<Tag<'_, 0>>()] = [(); 3 * size_of::<usize>()];

#[doc(hidden)]
pub enum ReplyFailure<'d> {
    Server(server::Diagnostic<resident::State<'d>>),
    GroupServer,
    Failed(crate::Error),
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Row<S>(S);

impl<S: AsRef<[u8]>> Row<S> {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<'d> Row<Stored<'d>> {
    pub(crate) const fn new(stored: Stored<'d>) -> Self {
        Self(stored)
    }

    pub(crate) fn rows(&self) -> impl Iterator<Item = protocol::Wire<'_>> {
        self.0.slices().map(protocol::Wire::from_raw)
    }
}

impl usage::Footprint for Row<Stored<'_>> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(
            protocol::Wire::from(self).length().get(),
            NonZero::<u32>::MIN,
        )
    }
}

const _: [(); size_of::<crate::ReplyRow<'_>>()] = [(); size_of::<Shared<resident::State<'_>>>()];

pub(crate) struct GroupServer;

#[doc(hidden)]
pub struct Payload<'port, 'd>(crate::Node<'port, 'd>);

impl<'port, 'd> Payload<'port, 'd> {
    pub(crate) const fn from_node(node: crate::Node<'port, 'd>) -> Self {
        Self(node)
    }

    pub(crate) fn into_source(self) -> Result<Row<Bytes<'port, 'd>>, crate::Error> {
        let (row, split) = self.0.try_split()?;
        Ok(Row(Bytes::new(row.0.into_shared().into(), split.bytes)))
    }
}

impl<'p, 'd> Row<Bytes<'p, 'd>> {
    pub(crate) fn bytes(&self) -> &Bytes<'p, 'd> {
        &self.0
    }
}

impl Payload<'_, '_> {
    pub(crate) fn wire(&self) -> protocol::Wire<'_> {
        protocol::Wire::from(self.0.get())
    }
}

impl AsRef<[u8]> for Payload<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        self.0.get().as_slice()
    }
}

impl<'d> ReplyFailure<'d> {
    pub fn kind(&self) -> crate::reply::Kind<'_, 'd> {
        match self {
            Self::Server(error) => crate::reply::Kind::Server(error.primary()),
            Self::GroupServer => {
                crate::reply::Kind::Driver(&crate::Error::Protocol(Reason::GroupReply))
            }
            Self::Failed(error) => crate::reply::Kind::Driver(error),
        }
    }
}

impl<'d, const ID: u8> From<ReplyFailure<'d>> for Error<'d, ID> {
    fn from(cause: ReplyFailure<'d>) -> Self {
        match cause {
            ReplyFailure::Server(error) => Self::Server(error),
            ReplyFailure::GroupServer => crate::Error::Protocol(Reason::GroupReply).into(),
            ReplyFailure::Failed(error) => error.into(),
        }
    }
}

impl usage::Footprint for ReplyFailure<'_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        match self {
            Self::Server(error) => usage::Footprint::footprint(error),
            Self::GroupServer | Self::Failed(_) => usage::Usage::ZERO,
        }
    }
}

impl From<&crate::Error> for ReplyFailure<'_> {
    fn from(cause: &crate::Error) -> Self {
        Self::Failed(*cause)
    }
}

impl From<&GroupServer> for ReplyFailure<'_> {
    fn from(_: &GroupServer) -> Self {
        Self::GroupServer
    }
}

pub(crate) struct Lane<'life, 'd: 'life, const ID: u8, P: ready::Policy> {
    entry: Entry<'life, 'd, ID, P>,
    pub(crate) lane: Orders<'life, 'd, ID>,
    region: &'life mut region::Token<region::Identity<'d>>,
}

impl<'life, 'd, const ID: u8, P: ready::Policy> Lane<'life, 'd, ID, P> {
    pub(crate) fn new<I: port::Instance<Policy = P>>(
        port: &'life port::Port<'d, I, ID>,
        entry: Entry<'life, 'd, ID, P>,
        region: &'life mut region::Token<region::Identity<'d>>,
    ) -> Self {
        Self {
            entry,
            lane: port.responses.lane(entry.slot().lane),
            region,
        }
    }

    pub(crate) fn set_receive(&mut self, active: bool) {
        self.entry.set_receive(active, self.lane, self.region);
    }

    pub(crate) fn depth(&mut self) -> order::Depth {
        self.lane.depth(self.region)
    }

    pub(crate) fn try_flush<I: port::Instance<Policy = P>>(
        self,
        port: &port::Port<'d, I, ID>,
        sink: &metadata::Queue<'_, 'd, crate::RequestFrame<'d>>,
    ) -> Result<(), crate::Error> {
        if let Some(sync) = self.entry.slot().auto_sync()
            && port.requests.lane(self.entry.slot()).is_empty(self.region)
        {
            let frame = NonEmpty::try_new(crate::RequestFrame::Borrowed(encode::SYNC))?;
            requests::try_insert(sink, self.region, frame)?;
            sync.commit(&port.shared);
        }
        Ok(())
    }

    pub(crate) fn reindex(&mut self, depth: order::Depth) {
        self.entry.reindex(depth);
    }

    pub(crate) fn settle(mut self, status: Status, depth: order::Depth) -> Option<Readiness> {
        self.entry.try_settle(status, depth)
    }

    pub(crate) fn failed(&mut self, changed: Option<order::Depth>) {
        let depth = changed.unwrap_or_else(|| self.depth());
        self.reindex(depth);
    }

    pub(crate) fn current(&self, expected: Batch) -> Result<Option<&Tag<'d, ID>>, crate::Error> {
        Tag::current(self.lane.front_tag(self.region), expected)
    }

    pub(crate) fn ordered(&mut self) -> Push<'_, 'life, 'd, ID> {
        Push::new(self.lane, self.region)
    }
}
