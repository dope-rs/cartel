use crate::{
    api::results::group::Position,
    port::{
        self,
        ready::{self, entries::Entry},
        requests::{self, Boundary},
        sessions::peers::{Readiness, Status},
    },
    protocol::{self, Reason, encode},
    reply::{Error, server},
};
use cartel_core::{
    memory,
    reply::{self, order, usage},
};
use dope::{
    core::driver::route::KeyTag,
    manifold::{
        client::conn,
        network::conn::egress::metadata,
    },
};
use o3::{
    base::cell::region,
    buffer::{self, bytes::bounded, hold, resident, storage::Shared},
    depot::arena::pool::{self, shared},
};
use std::{cmp::Ordering, mem::MaybeUninit, num::NonZero, ptr::NonNull};

mod batch;
pub(crate) mod groups;

pub(crate) use batch::Batch;

type Orders<'port, 'd> =
    reply::raw::Lane<'port, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Tag<'d>>;

pub struct Tag<'d> {
    pub(crate) batch: Batch,
    pub(crate) kind: Kind<'d>,
}

pub(crate) enum Kind<'d> {
    Command,
    Ready,
    Required,
    Begin,
    Commit,
    Group(
        u32,
        NonNull<region::Value<region::Identity<'d, 1>, groups::Collector>>,
    ),
    Last(
        u32,
        NonNull<region::Value<region::Identity<'d, 1>, groups::Collector>>,
    ),
    Sync(
        NonNull<
            pool::raw::Entry<
                shared::Resident<region::Value<region::Identity<'d, 1>, groups::Collector>>,
            >,
        >,
    ),
}

impl<'d> Tag<'d> {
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
    pub(crate) fn diagnostic(
        &self,
    ) -> Option<(
        &region::Value<region::Identity<'d, 1>, groups::Collector>,
        Position,
    )> {
        match &self.kind {
            Kind::Group(index, group) | Kind::Last(index, group) => {
                // SAFETY: this ordered command precedes its same collector's live Sync edge.
                Some((
                    unsafe { group.as_ref() },
                    Position::Command(*index as usize),
                ))
            }
            Kind::Sync(edge) => {
                // SAFETY: this Tag owns the same initialized collector edge throughout the borrow.
                Some((
                    unsafe { pool::raw::Shared::value_ptr(*edge).as_ref() },
                    Position::Sync,
                ))
            }
            Kind::Command | Kind::Ready | Kind::Required | Kind::Begin | Kind::Commit => None,
        }
    }
}

impl<'d> Tag<'d> {
    pub(crate) fn release<'a>(self, lane: Orders<'a, 'd>) {
        if let Kind::Sync(edge) = self.kind {
            // SAFETY: this exact Sync transfers its one live counted edge back to its original Access.
            let owner = unsafe { pool::raw::Shared::from_raw(edge) };
            groups::Collector::release(owner, lane);
        }
    }
}
impl<'d> Tag<'d> {
    pub(crate) fn settle<'s>(
        mut removed: order::raw::Removed<'_, 's, 'd, Self>,
        lane: Orders<'s, 'd>,
    ) -> order::Depth {
        if let Some(tag) = removed.take_tag() {
            tag.release(lane);
        }
        removed.into()
    }

    pub(crate) fn complete<'s>(
        selected: reply::raw::Push<'_, 's, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Self>,
        lane: Orders<'s, 'd>,
    ) -> order::Depth {
        selected
            .complete_tag()
            .map_or(order::Depth::ZERO, |popped| Self::settle(popped, lane))
    }

    pub(crate) fn fail<'s, C>(
        selected: reply::raw::Push<'_, 's, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Self>,
        lane: Orders<'s, 'd>,
        cause: &C,
    ) -> Option<order::Depth>
    where
        ReplyFailure<'d>: for<'a> From<&'a C>,
    {
        Some(Self::settle(selected.fail_tag(cause)?, lane))
    }
}

impl<'life, 'd: 'life, const ID: u8, P: ready::Policy> Lane<'life, 'd, ID, P> {
    pub(crate) fn complete(mut self) {
        let lane = self.lane;
        let depth = Tag::complete(reply::raw::Push::new(lane, self.region), lane);
        self.reindex(depth);
    }
}

impl<'d> Row<'d> {
    pub(crate) fn wire(&self) -> protocol::Wire<'_> {
        // SAFETY: retention preserves the admitted frame's unchanged bytes and u32 extent.
        protocol::Wire::from_raw(unsafe { bounded::raw::Input::new(self.0.as_ref()) })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    pub(crate) fn try_retain<S, const COLLECTED: bool>(
        place: &mut MaybeUninit<Self>,
        payload: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        logical: u32,
        headroom: usize,
    ) -> Result<(), hold::Error>
    where
        S: hold::raw::Retain<'d> + ?Sized,
    {
        // SAFETY: this is the sole field of the exclusive, uninitialized Row.
        // The raw projection reads no value and borrows only that field.
        let place = unsafe {
            &mut *(&raw mut (*place.as_mut_ptr()).0).cast::<MaybeUninit<Shared<hold::Owner<'d>>>>()
        };
        if let Some(logical) = NonZero::new(logical as usize) {
            if memory::RETENTION.can_share(logical, &payload) {
                S::try_retain(payload, budget, place)
            } else if let Ok(true) = S::try_share(payload, budget, headroom, place) {
                Ok(())
            } else {
                S::try_copy(payload, budget, place)
            }
        } else if COLLECTED {
            S::try_copy(payload, budget, place)
        } else {
            place.write(Shared::<hold::Owner<'_>>::EMPTY);
            Ok(())
        }
    }
}

const _: [(); size_of::<Tag<'_>>()] = [(); 3 * size_of::<usize>()];

#[doc(hidden)]
pub struct Row<'d>(Shared<hold::Owner<'d>>);

const _: [(); size_of::<Row<'_>>()] = [(); size_of::<Shared<resident::State<'_>>>()];

#[doc(hidden)]
pub enum ReplyFailure<'d> {
    Server(server::Diagnostic<'d>),
    GroupServer,
    Failed(crate::Error),
}

pub(crate) struct GroupServer;

#[doc(hidden)]
pub struct Payload<'port, 'd>(crate::Node<'port, 'd>);

impl<'port, 'd> Payload<'port, 'd> {
    pub(crate) const fn from_node(
        node: crate::Node<'port, 'd>,
    ) -> Self {
        Self(node)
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
            Self::Server(error) => crate::reply::Kind::Server(error.fields()),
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

impl usage::Footprint for Row<'_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.0.as_ref().len() as u32, NonZero::<u32>::MIN)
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
    pub(crate) lane: Orders<'life, 'd>,
    region: &'life mut region::Token<region::Identity<'d>>,
}

impl<'life, 'd: 'life, const ID: u8, P: ready::Policy> Lane<'life, 'd, ID, P> {
    pub(crate) fn new<I: port::Instance<Policy = P>>(
        port: &'life port::Port<'d, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        entry: Entry<'life, 'd, ID, P>,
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
    ) -> reply::raw::Push<'_, 'life, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Tag<'d>> {
        reply::raw::Push::new(self.lane, self.region)
    }
}
