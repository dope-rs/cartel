use std::{cmp::Ordering, num::NonZero, ptr::NonNull};

use cartel_core::reply::{self, order, retain, usage};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{
    base::cell::region,
    buffer,
    buffer::{Residency as _, bytes::bounded, hold},
};

use crate::{
    api::{
        results::{group::Position, source},
        traits::sealed::Sealed,
    },
    port::{
        self,
        requests::{self, Boundary},
    },
    protocol::{
        self, Reason, frame,
        runtime::{ready, tx::poll},
    },
    reply::{Error, server},
};

mod batch;
pub(crate) mod groups;

pub(crate) use batch::Batch;

pub(crate) type Orders<'port, 'd> =
    reply::Lane<'port, 'd, Row<'d>, ReplyFailure<'d>, Tag<'d>>;

pub(crate) type Registration<'port, 'd> =
    reply::recv::Registration<'port, 'd, Row<'d>, ReplyFailure<'d>, Tag<'d>>;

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
    Sync(NonNull<o3::depot::arena::pool::Entry<
        o3::depot::arena::pool::shared::Resident<groups::State<'d>>,
    >>),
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
    use super::{Kind, Position, Tag, groups, Orders, Lane, reply, order, ready};

    impl<'d> Tag<'d> {
        pub(crate) fn diagnostic(&self) -> Option<(&groups::State<'d>, Position)> {
            match &self.kind {
                Kind::Group(index, group) | Kind::Last(index, group) => {
                    // SAFETY: this ordered command precedes its same collector's live Sync edge.
                    Some((unsafe { group.as_ref() }, Position::Command(*index as usize)))
                }
                Kind::Sync(edge) => {
                    // SAFETY: this Tag owns the same initialized collector edge throughout the borrow.
                    Some((
                        unsafe { o3::depot::arena::pool::Shared::value_ptr(*edge).as_ref() },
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
                let owner = unsafe { o3::depot::arena::pool::Shared::from_raw(edge) };
                Self::release(owner, lane);
            }
        }
    }
    impl<'d> Tag<'d> {
        fn finish<'s>(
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
            selected: reply::Push<'_, 's, 'd, super::Row<'d>, super::ReplyFailure<'d>, Self>,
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
            selected: reply::Push<'_, 's, 'd, super::Row<'d>, super::ReplyFailure<'d>, Self>,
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
}

const _: [(); std::mem::size_of::<Tag<'static>>()] =
    [(); 3 * std::mem::size_of::<usize>()];

#[doc(hidden)]
pub struct Row<'d>(hold::Retained<'d>);

impl Sealed for Row<'_> {}

impl source::Payload for Row<'_> {
    fn wire(&self) -> protocol::Wire<'_> {
        // SAFETY: RowPlan retains the admitted frame's unchanged bytes and u32 extent.
        protocol::Wire::from_raw(unsafe { bounded::raw::Input::new(self.0.as_slice()) })
    }
}

const _: [(); size_of::<Row<'static>>()] =
    [(); size_of::<buffer::resident::Shared<'static>>()];

#[doc(hidden)]
pub enum ReplyFailure<'d> {
    Server(server::Diagnostic<'d>),
    GroupServer,
    Failed(crate::Error),
}

pub(crate) struct GroupServer;

pub(crate) struct RowPlan<'input, 'd, R: buffer::Cursor> {
    payload: hold::scope::Deferred<'input, 'd, R>,
    headroom: usize,
}

pub struct Run<T> {
    value: T,
    bytes: u32,
    rows: NonZero<u32>,
}

impl<T> Run<T> {
    fn amount(&self) -> usage::Counted {
        usage::Counted::new(self.bytes, self.rows)
    }
}

impl<'input, 'd, R: buffer::Cursor> RowPlan<'input, 'd, R> {
    pub(crate) fn row(payload: frame::Payload<'input, 'd, R>, headroom: usize) -> Self {
        Self {
            payload: payload.into_inner(),
            headroom,
        }
    }

    #[inline(always)]
    fn try_retain(self, logical: usize) -> Result<Row<'d>, (Self, hold::Error)>
    where
        R: hold::raw::Retain<'d>,
    {
        let mut payload = self.payload.bind(hold::Policy::share());
        match cartel_core::memory::RETENTION.choose(logical, || payload.ceiling()) {
            hold::Choice::Copy => {
                if let Ok(Some(owner)) = payload.try_retain_with(self.headroom) {
                    return Ok(Row(owner));
                }
                payload = payload.defer().bind(hold::Policy::compact());
            }
            hold::Choice::Empty => payload = payload.defer().bind(hold::Policy::compact()),
            hold::Choice::Share => {}
        }
        match payload.try_retain() {
            Ok(owner) => Ok(Row(owner)),
            Err(error) => Err((
                Self {
                    payload: payload.defer(),
                    headroom: self.headroom,
                },
                error,
            )),
        }
    }
}

impl<'d, R: buffer::Cursor + hold::raw::Retain<'d>> usage::Build<Row<'d>> for RowPlan<'_, 'd, R> {
    type Error = (Self, hold::Error);

    fn usage(&self) -> usage::Counted {
        usage::Counted::new(self.payload.as_slice().len() as u32, NonZero::<u32>::MIN)
    }

    fn try_build(self) -> Result<Row<'d>, Self::Error> {
        let len = self.payload.as_slice().len();
        self.try_retain(len)
    }
}

impl<'input, 'd, R: buffer::Cursor> Run<RowPlan<'input, 'd, R>> {
    pub(crate) fn new(
        payload: frame::Payload<'input, 'd, R>,
        rows: NonZero<u32>,
        headroom: usize,
    ) -> Self {
        // The codec counted complete frames, and retention preserves their exact byte range.
        let bytes =
            payload.as_slice().len() - rows.get() as usize * port::config::FRAME_HEADER_BYTES;
        Self {
            value: RowPlan::row(payload, headroom),
            bytes: bytes as u32,
            rows,
        }
    }
}

impl<'d, R: buffer::Cursor + hold::raw::Retain<'d>> usage::Build<Run<Row<'d>>>
    for Run<RowPlan<'_, 'd, R>>
{
    type Error = (Self, hold::Error);

    fn usage(&self) -> usage::Counted {
        self.amount()
    }

    fn try_build(self) -> Result<Run<Row<'d>>, Self::Error> {
        let Self { value, bytes, rows } = self;
        value
            .try_retain(bytes as usize)
            .map(|value| Run { value, bytes, rows })
            .map_err(|(value, error)| (Run { value, bytes, rows }, error))
    }
}

impl<'d> usage::Grouped for Row<'d> {
    type Group = Run<Self>;
}

impl usage::Footprint for Run<Row<'_>> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        self.amount()
    }
}

impl<'d> From<Run<Row<'d>>> for Row<'d> {
    fn from(run: Run<Row<'d>>) -> Self {
        run.value
    }
}

#[doc(hidden)]
pub struct Payload<'port, 'd>(retain::Node<'port, 'd, Row<'d>>);

impl<'port, 'd> Payload<'port, 'd> {
    pub(crate) const fn from_node(node: retain::Node<'port, 'd, Row<'d>>) -> Self {
        Self(node)
    }
}

impl Sealed for Payload<'_, '_> {}

impl source::Payload for Payload<'_, '_> {
    fn wire(&self) -> protocol::Wire<'_> {
        self.0.get().wire()
    }
}

impl AsRef<[u8]> for Payload<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        source::Payload::as_slice(self)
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
        usage::Counted::new(self.0.as_slice().len() as u32, NonZero::<u32>::MIN)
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
    entry: ready::Entry<'life, 'd, ID, P>,
    pub(crate) lane: Orders<'life, 'd>,
    region: &'life mut region::Token<region::Identity<'d>>,
}

impl<'life, 'd: 'life, const ID: u8, P: ready::Policy>
    Lane<'life, 'd, ID, P>
{
    pub(crate) fn new<I: port::Instance<Policy = P>>(
        port: &'life port::Port<'d, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        entry: ready::Entry<'life, 'd, ID, P>,
        region: &'life mut region::Token<region::Identity<'d>>,
    ) -> Self {
        Self {
            entry,
            lane: port.lane(conn.lane()),
            region,
        }
    }

    pub(crate) fn set_receiving(&mut self, receiving: bool) {
        self.entry
            .set_receiving(receiving, self.lane, self.region);
    }

    pub(crate) fn depth(&mut self) -> order::Depth {
        self.lane.depth(self.region)
    }

    pub(crate) fn try_flush<I: port::Instance<Policy = P>>(
        self,
        port: &port::Port<'d, I, ID>,
        sink: &requests::Sink<'_, 'd>,
    ) -> Result<(), crate::Error> {
        if let Some(sync) = self.entry.slot().automatic_sync()
            && port.queue_lane(self.lane.index()).is_empty(self.region)
        {
            let frame = requests::Body::Borrowed(protocol::encode::SYNC).try_complete()?;
            requests::try_insert(sink, self.region, frame)?;
            port.shared.commit_sync(sync);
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

    pub(crate) fn current(
        &self,
        expected: Batch,
    ) -> Result<Option<&Tag<'d>>, crate::Error> {
        Tag::current(self.lane.front_tag(self.region), expected)
    }

    pub(crate) fn ordered(
        &mut self,
    ) -> reply::Push<'_, 'life, 'd, Row<'d>, ReplyFailure<'d>, Tag<'d>>
    {
        self.lane.select(self.region)
    }
}
