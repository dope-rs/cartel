use o3::buffer::storage::Shared;
use std::{cmp::Ordering, num::NonZero, ptr::NonNull};

use cartel_core::reply::{self, order, retain, usage};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{
    base::cell::region,
    buffer,
    buffer::{Residency as _, bytes::bounded, hold, resident},
};

use crate::{
    api::results::group::Position,
    port::{
        self, Entry, poll, ready,
        requests::{self, Boundary},
    },
    protocol::{self, Reason},
    reply::{Error, server},
};

mod batch;
pub(crate) mod groups;

pub(crate) use batch::Batch;

pub(crate) type Orders<'port, 'd> =
    reply::Lane<'port, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Tag<'d>>;

pub(crate) type Registration<'port, 'd> =
    reply::recv::Registration<'port, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Tag<'d>>;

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
    Group(u32, NonNull<groups::State<'d>>),
    Last(u32, NonNull<groups::State<'d>>),
    Sync(
        NonNull<
            o3::depot::arena::pool::raw::Entry<
                o3::depot::arena::pool::shared::Resident<groups::State<'d>>,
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

mod raw {
    use super::{
        Kind, Lane, NonZero, Orders, Position, Row, Shared, Tag, bounded, buffer, groups, hold,
        order, protocol, ready, reply, resident, usage,
    };

    impl<'d> Tag<'d> {
        pub(crate) fn diagnostic(&self) -> Option<(&groups::State<'d>, Position)> {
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
                        unsafe { o3::depot::arena::pool::raw::Shared::value_ptr(*edge).as_ref() },
                        Position::Sync,
                    ))
                }
                Kind::Command | Kind::Ready | Kind::Required | Kind::Begin | Kind::Commit => None,
            }
        }
    }

    impl<'d> groups::Access<'d> {
        pub(crate) fn release_tag<'a>(tag: Tag<'d>, lane: Orders<'a, 'd>) {
            if let Kind::Sync(edge) = tag.kind {
                // SAFETY: this exact Sync transfers its one live counted edge back to its original Access.
                let owner = unsafe { o3::depot::arena::pool::raw::Shared::from_raw(edge) };
                groups::Release::release(owner, lane);
            }
        }
    }
    impl<'d> Tag<'d> {
        pub(crate) fn finish<'s>(
            order: reply::raw::Order<'_, 's, 'd, Self>,
            signal: &mut reply::raw::Signal<'d>,
            lane: Orders<'s, 'd>,
        ) -> order::Depth {
            order.cancel_entry();
            let (depth, tag) = order.take();
            if let Some(tag) = tag {
                groups::Access::release_tag(tag, lane);
            }
            signal.notify();
            depth
        }

        fn closed<'s>(
            order: reply::raw::Order<'_, 's, 'd, Self>,
            end: &reply::raw::End<super::ReplyFailure<'d>>,
            lane: Orders<'s, 'd>,
        ) -> order::Depth {
            if matches!(end, reply::raw::End::Drained) {
                // SAFETY: this exact selected end is Drained.
                let (depth, tag, retired) = unsafe { order.retire() };
                if let Some(tag) = tag {
                    groups::Access::release_tag(tag, lane);
                }
                if let Some(retired) = retired {
                    unsafe { lane.defer_retire(retired) };
                }
                depth
            } else {
                let (depth, tag) = order.take();
                if let Some(tag) = tag {
                    groups::Access::release_tag(tag, lane);
                }
                depth
            }
        }

        pub(crate) fn complete<'s>(
            selected: reply::Push<
                '_,
                's,
                'd,
                super::Row<'d>,
                usage::Counted,
                super::ReplyFailure<'d>,
                Self,
            >,
            lane: Orders<'s, 'd>,
        ) -> order::Depth {
            let Some((order, end, signal)) = (unsafe { selected.parts() }) else {
                return order::Depth::ZERO;
            };
            match end {
                reply::raw::End::Open => {
                    *end = reply::raw::End::Complete;
                    Self::finish(order, signal, lane)
                }
                end => Self::closed(order, end, lane),
            }
        }

        pub(crate) fn fail<'s, C>(
            selected: reply::Push<
                '_,
                's,
                'd,
                super::Row<'d>,
                usage::Counted,
                super::ReplyFailure<'d>,
                Self,
            >,
            lane: Orders<'s, 'd>,
            cause: &C,
        ) -> Option<order::Depth>
        where
            super::ReplyFailure<'d>: for<'a> From<&'a C>,
        {
            let (order, end, signal) = unsafe { selected.parts() }?;
            Some(match end {
                reply::raw::End::Open => {
                    // SAFETY: the selected Open end consumes this zero-resource typed error.
                    unsafe { end.fail_zero(cause) };
                    Self::finish(order, signal, lane)
                }
                end => Self::closed(order, end, lane),
            })
        }
    }

    impl<'life, 'd: 'life, const ID: u8, P: ready::Policy> Lane<'life, 'd, ID, P> {
        pub(crate) fn complete(mut self) {
            let lane = self.lane;
            let depth = Tag::complete(lane.select(self.region), lane);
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

        #[inline(always)]
        pub(crate) fn try_retain<S, const COLLECTED: bool>(
            place: &mut std::mem::MaybeUninit<Self>,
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
                &mut *(&raw mut (*place.as_mut_ptr()).0)
                    .cast::<std::mem::MaybeUninit<Shared<hold::Owner<'d>>>>()
            };
            if let Some(logical) = NonZero::new(logical as usize) {
                if cartel_core::memory::RETENTION.can_share(logical, &payload) {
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
}

const _: [(); std::mem::size_of::<Tag<'static>>()] = [(); 3 * std::mem::size_of::<usize>()];

#[doc(hidden)]
pub struct Row<'d>(Shared<hold::Owner<'d>>);

const _: [(); size_of::<Row<'static>>()] = [(); size_of::<Shared<resident::State<'static>>>()];

#[doc(hidden)]
pub enum ReplyFailure<'d> {
    Server(server::Diagnostic<'d>),
    GroupServer,
    Failed(crate::Error),
}

pub(crate) struct GroupServer;

#[doc(hidden)]
pub struct Payload<'port, 'd>(retain::Node<'port, 'd, Row<'d>, usage::Counted>);

impl<'port, 'd> Payload<'port, 'd> {
    pub(crate) const fn from_node(node: retain::Node<'port, 'd, Row<'d>, usage::Counted>) -> Self {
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

impl std::ops::Deref for Payload<'_, '_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_ref()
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

impl<const ID: u8> From<o3::mem::rc::Error> for Error<'_, ID> {
    fn from(cause: o3::mem::rc::Error) -> Self {
        crate::Error::ResponseRetain(cause).into()
    }
}

impl usage::Footprint for Row<'_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.0.as_ref().len() as u32, NonZero::<u32>::MIN)
    }
}

impl usage::Footprint for server::Diagnostic<'_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        usage::Usage::new(
            usage::Bytes::new(self.payload.resident()),
            usage::Values::new(1),
        )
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

    pub(crate) fn set_receiving(&mut self, receiving: bool) {
        self.entry.set_receive(receiving, self.lane, self.region);
    }

    pub(crate) fn depth(&mut self) -> order::Depth {
        self.lane.depth(self.region)
    }

    pub(crate) fn try_flush<I: port::Instance<Policy = P>>(
        self,
        port: &port::Port<'d, I, ID>,
        sink: &dope::manifold::network::connection::egress::Queue<'_, 'd, requests::Frame<'d>>,
    ) -> Result<(), crate::Error> {
        if let Some(sync) = self.entry.slot().auto_sync()
            && port.requests.lane(self.lane.index()).is_empty(self.region)
        {
            let frame = requests::Body::Borrowed(protocol::encode::SYNC).try_complete()?;
            requests::try_insert(sink, self.region, frame)?;
            sync.commit(&port.shared);
        }
        Ok(())
    }

    pub(crate) fn reindex(&mut self, depth: order::Depth) {
        self.entry.reindex(depth);
    }

    pub(crate) fn settle(
        mut self,
        status: poll::Status,
        depth: order::Depth,
    ) -> Option<poll::Readiness> {
        self.entry.try_settle(status, depth)
    }

    pub(crate) fn after_failure(&mut self, changed: Option<order::Depth>) {
        let depth = changed.unwrap_or_else(|| self.depth());
        self.reindex(depth);
    }

    pub(crate) fn current(&self, expected: Batch) -> Result<Option<&Tag<'d>>, crate::Error> {
        Tag::current(self.lane.front_tag(self.region), expected)
    }

    pub(crate) fn ordered(
        &mut self,
    ) -> reply::Push<'_, 'life, 'd, Row<'d>, usage::Counted, ReplyFailure<'d>, Tag<'d>> {
        self.lane.select(self.region)
    }
}
