use crate::{
    port::{
        self, Orders, ready,
        requests::{self, Boundary},
        sessions::peers::{Readiness, Status},
    },
    protocol::{self, Reason, encode},
    reply::{Error, server},
};
use cartel_core::{
    Bytes, memory,
    reply::{self, order, usage},
};
use dope::{
    core::driver::route::KeyTag,
    manifold::{client::conn, network::conn::egress::metadata},
};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident, storage::Shared},
    depot::{
        self,
        arena::pool::{self, shared},
    },
};
use std::{cmp::Ordering, mem::MaybeUninit, num::NonZero, ptr::NonNull};

mod batch;
pub mod groups;
pub(crate) mod raw;

pub(crate) use batch::Batch;
type State<'d> = region::Value<region::Identity<'d, 1>, groups::raw::Collector>;
type Edge<'d> = NonNull<pool::raw::Entry<shared::Resident<State<'d>>>>;
type Watch<'d> = NonNull<depot::raw::Entry<raw::Notice<'d>>>;

pub(crate) enum Kind<'d> {
    Sync(Edge<'d>),
    Each(Watch<'d>),
    EachRequired(Watch<'d>),
    Required,
    Command,
    Ready,
    Begin,
    Commit,
    Group(u32, NonNull<State<'d>>),
    Last(u32, NonNull<State<'d>>),
}

pub struct Tag<'d> {
    pub(crate) batch: Batch,
    pub(crate) kind: Kind<'d>,
}

impl<'d> Tag<'d> {
    /// # Safety
    /// The batch must keep the notice, inbox and receiving alarm pinned and live until
    /// this tag settles, or synchronously detach the notice before releasing its receiver.
    pub(crate) unsafe fn watch(&mut self, notice: Watch<'d>) {
        self.kind = match self.kind {
            Kind::Ready => Kind::Each(notice),
            Kind::Required => Kind::EachRequired(notice),
            _ => unreachable!("boundary"),
        }
    }

    pub(crate) fn unwatch(&mut self) {
        match self.kind {
            Kind::Each(_) => self.kind = Kind::Ready,
            Kind::EachRequired(_) => self.kind = Kind::Required,
            _ => {}
        }
    }

    pub(crate) const fn new(batch: Batch, boundary: Boundary) -> Self {
        Self {
            batch,
            kind: match boundary {
                Boundary::Open => Kind::Command,
                Boundary::Close | Boundary::Group | Boundary::External => Kind::Ready,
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

    pub(crate) fn kind(&self) -> &Kind<'d> {
        &self.kind
    }
}

impl<'d> Tag<'d> {
    pub(crate) fn settle<'s>(
        mut removed: order::raw::Removed<'_, 's, 'd, Self>,
        lane: Orders<'s, 'd>,
    ) -> order::Depth {
        use groups::raw::Release;
        if let Some(owner) = removed.take_tag().and_then(Release::take) {
            owner.settle(lane);
        }
        removed.into()
    }

    pub(crate) fn complete<'s>(
        selected: reply::raw::Push<
            '_,
            's,
            'd,
            crate::ReplyRow<'d>,
            usage::Counted,
            ReplyFailure<'d>,
            Self,
        >,
        lane: Orders<'s, 'd>,
    ) -> order::Depth {
        selected
            .complete_tag()
            .map_or(order::Depth::ZERO, |popped| Self::settle(popped, lane))
    }

    pub(crate) fn fail<'s, C>(
        selected: reply::raw::Push<
            '_,
            's,
            'd,
            crate::ReplyRow<'d>,
            usage::Counted,
            ReplyFailure<'d>,
            Self,
        >,
        lane: Orders<'s, 'd>,
        cause: &C,
    ) -> Option<order::Depth>
    where
        ReplyFailure<'d>: for<'a> From<&'a C>,
    {
        Some(Self::settle(selected.fail_tag(cause)?, lane))
    }
}

impl<const ID: u8, P: ready::Policy> Lane<'_, '_, ID, P> {
    pub(crate) fn complete(mut self) {
        let lane = self.lane;
        let depth = Tag::complete(reply::raw::Push::new(lane, self.region), lane);
        self.reindex(depth);
    }
}

const _: [(); size_of::<Tag<'_>>()] = [(); 3 * size_of::<usize>()];

#[doc(hidden)]
pub enum ReplyFailure<'d> {
    Server(server::Diagnostic<'d>),
    GroupServer,
    Failed(crate::Error),
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Row<S>(S);

impl<S: AsRef<[u8]>> Row<S> {
    pub(crate) fn wire(&self) -> protocol::Wire<'_> {
        protocol::Wire::from_raw(port::raw::extent(self))
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<'d> Row<Shared<hold::Owner<'d>>> {
    pub(crate) fn try_retain<S: hold::raw::Retain<'d> + ?Sized, const COLLECTED: bool>(
        place: &mut MaybeUninit<Self>,
        payload: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        logical: u32,
        headroom: usize,
    ) -> Result<(), hold::Error> {
        let place = port::raw::backing(place);
        if let Some(length) = NonZero::new(logical as usize) {
            if memory::RETENTION.can_share(length, &payload) {
                return S::try_retain(payload, budget, place);
            }
            if let Ok(true) = S::try_share(payload, budget, headroom, place) {
                return Ok(());
            }
        } else if !COLLECTED {
            place.write(Shared::<hold::Owner<'_>>::EMPTY);
            return Ok(());
        }
        S::try_copy(payload, budget, place)
    }
}

impl usage::Footprint for Row<Shared<hold::Owner<'_>>> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.wire().length().get(), NonZero::<u32>::MIN)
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
        let (row, held) = self.0.try_split()?;
        Ok(Row(Bytes::new(row.0.into(), held.into_parts().0)))
    }
}

impl<'p, 'd> Row<Bytes<'p, 'd>> {
    pub(crate) fn bytes(&self) -> &Bytes<'p, 'd> {
        &self.0
    }
}

impl Payload<'_, '_> {
    pub(crate) fn wire(&self) -> protocol::Wire<'_> {
        self.0.get().wire()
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
            Self::Server(error) => error.kind(),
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
    entry: ready::raw::Entry<'life, 'd, ID, P>,
    pub(crate) lane: Orders<'life, 'd>,
    region: &'life mut region::Token<region::Identity<'d>>,
}

impl<'life, 'd, const ID: u8, P: ready::Policy> Lane<'life, 'd, ID, P> {
    pub(crate) fn new<I: port::Instance<Policy = P>>(
        port: &'life port::Port<'d, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        entry: ready::raw::Entry<'life, 'd, ID, P>,
        region: &'life mut region::Token<region::Identity<'d>>,
    ) -> Self {
        Self {
            entry,
            lane: port.lane(conn.lane()),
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
        sink: &metadata::Queue<'_, 'd, requests::Frame<'d>>,
    ) -> Result<(), crate::Error> {
        if let Some(sync) = self.entry.slot().auto_sync()
            && port.requests.lane(self.lane.index()).is_empty(self.region)
        {
            let frame = requests::Body::Borrowed(encode::SYNC).try_complete()?;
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

    pub(crate) fn current(&self, expected: Batch) -> Result<Option<&Tag<'d>>, crate::Error> {
        Tag::current(self.lane.front_tag(self.region), expected)
    }

    pub(crate) fn ordered(
        &mut self,
    ) -> reply::raw::Push<
        '_,
        'life,
        'd,
        crate::ReplyRow<'d>,
        usage::Counted,
        ReplyFailure<'d>,
        Tag<'d>,
    > {
        reply::raw::Push::new(self.lane, self.region)
    }
}
