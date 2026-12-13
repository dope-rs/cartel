//! Bounded diagnostics for explicitly synchronized PostgreSQL commands.

use crate::{
    Error::{GroupDisabled, GroupOwnerCapacity, GroupRecordCapacity},
    api::results::group::{Diagnostic, Position},
    port::{
        self, Build, Orders, Owner, Responses, State,
        config::{Error, Groups},
        replies::{self, Batch, Kind, Tag},
        requests::Boundary,
    },
    protocol::encode::bind::owned,
    reply::{self, Code, server},
    schema::TypedQuery,
};
use cartel_core::reply::{
    recv::{Accepted, attach},
    usage,
};
use dope::manifold::network::conn::egress::NonEmpty;
use dope_fiber::reply::retain;
use o3::{
    base::cell::region,
    buffer::pool::{Frozen, Span, owners::records, state},
    depot::{arena::pool, capacity, queue::pool::fair::credit},
};
use std::{mem::ManuallyDrop, ops::DerefMut};

#[derive(Clone, Copy)]
pub(crate) struct Plan {
    usage: usage::Usage,
    groups: capacity::Count,
    records: records::Plan<Position>,
}

impl Plan {
    pub(crate) const fn allocated(self) -> usize {
        self.records.bytes()
    }

    pub(crate) fn try_new(limits: Groups) -> Result<Self, Error> {
        let groups = capacity::Count::try_from(limits.active.get()).map_err(Error::GroupSlots)?;
        let records = records::Plan::try_new(limits.active, limits.records, limits.bytes).map_err(
            |error| match error {
                records::LayoutError::Overflow => Error::GroupRecordsOverflow {
                    groups: limits.active,
                    records: limits.records,
                },
                records::LayoutError::Records(error) => Error::GroupRecordsLayout(error),
                records::LayoutError::Bytes(error) => match limits.active.checked_mul(limits.bytes)
                {
                    Some(_) => Error::GroupPool(error),
                    None => Error::GroupBytesOverflow {
                        groups: limits.active,
                        bytes: limits.bytes,
                    },
                },
            },
        )?;
        Ok(Self {
            usage: usage::Usage::new(usage::Bytes::new(limits.bytes.get()), limits.records.get()),
            groups,
            records,
        })
    }
}

type Rows<S = state::Uninit> = records::Batch<Position, b'C', { Code::LEN }, S>;

pub(crate) struct Access<'d, const ID: u8> {
    records: records::Store<Position>,
    owners: pool::raw::Pairs<State<'d, ID>>,
    region: region::Identity<'d, 1>,
    usage: usage::Usage,
}

pub(crate) struct Collector<'d, const ID: u8> {
    active: Option<(Rows, credit::Debit<'d, port::Path<ID>>)>,
}

pub(crate) struct Writer<'a, 'd, const N: usize, const ID: u8> {
    commands: Commands<N>,
    access: &'a Access<'d, ID>,
    owner: pool::raw::Pair<'a, State<'d, ID>>,
    records: Rows,
}

#[derive(Clone, Copy)]
struct Commands<const N: usize>(());

impl<const N: usize> Commands<N> {
    const ADMITTED: Self = {
        capacity::Limit::<{ u32::MAX as usize - 1 }>::fixed::<N>();
        Self(())
    };
}

impl<const N: usize, const ID: u8> From<((Batch, Commands<N>), usize)> for Tag<'_, ID> {
    fn from(((batch, _), index): ((Batch, Commands<N>), usize)) -> Self {
        Self {
            batch,
            kind: if index + 1 == N {
                Kind::Last(index as u32)
            } else {
                Kind::Group(index as u32)
            },
        }
    }
}

impl<'p, 'd: 'p, const N: usize, const ID: u8> port::Mode<'p, 'd, N, ID> for Writer<'p, 'd, N, ID> {
    type Observer = Option<Owner<'p, 'd, ID>>;
    type Credit = retain::Reservation<
        'p,
        'd,
        crate::ReplyRow<'d>,
        usage::Counted,
        replies::ReplyFailure<'d>,
        Tag<'d, ID>,
        false,
        1,
        port::Path<ID>,
    >;
    const ACCEPTED: Accepted = Accepted::Unit;
    fn boundary(&self) -> Boundary {
        Boundary::Group
    }
    fn credit(&mut self, lane: Orders<'p, 'd, ID>) -> Result<Self::Credit, attach::Error> {
        retain::Reservation::try_new(lane, self.access.usage).map_err(attach::Error::Payload)
    }
    fn publish(
        self,
        credit: Self::Credit,
        batch: Batch,
        _: Boundary,
    ) -> (
        credit::Members<impl DoubleEndedIterator<Item = Tag<'d, ID>>, N>,
        Tag<'d, ID>,
        Self::Observer,
    ) {
        let state = self.access.region.bind(Collector {
            active: Some((self.records, credit.detach())),
        });
        let (observed, owner) = self.owner.commit(state);
        (
            credit::Members::indexed((batch, self.commands)),
            Tag {
                batch,
                kind: Kind::Sync(ManuallyDrop::new(owner)),
            },
            Some(observed),
        )
    }
}

impl<'d, const ID: u8> Access<'d, ID> {
    pub(crate) fn try_new(layout: Plan, region: region::Identity<'d, 1>) -> Result<Self, Build> {
        let storage = layout.records.try_allocate().map_err(|error| match error {
            records::AllocError::Records(error) => Build::GroupRecords(error),
            records::AllocError::Slots(error) => Build::GroupRecordPool(error),
        })?;
        let owners = pool::raw::Pairs::try_new(layout.groups).map_err(Build::GroupOwners)?;
        let records = storage.try_pool().map_err(Build::GroupBytes)?;
        Ok(Self {
            owners,
            records,
            region,
            usage: layout.usage,
        })
    }

    fn writer<const N: usize>(&self) -> Result<Writer<'_, 'd, N, ID>, crate::Error> {
        let owner = self.owners.take().ok_or(GroupOwnerCapacity)?;
        let records = self.records.acquire().ok_or(GroupRecordCapacity)?;
        Ok(Writer {
            commands: Commands::ADMITTED,
            access: self,
            owner,
            records,
        })
    }
}

pub(crate) fn prepare<'p, 'd, Q: TypedQuery, const ID: u8, const N: usize>(
    port: &'p port::Port<'d, impl port::Instance, ID>,
    params: [Q::Params<'_>; N],
    frame: impl crate::api::Frame,
) -> Result<(NonEmpty<Span>, Writer<'p, 'd, N, ID>), crate::Error> {
    let writer = port.diagnostics.as_ref().ok_or(GroupDisabled)?.writer()?;
    let span = frame.try_acquire(&port.requests.frames)?;
    Ok((owned::<Q, _, true, N>(span, params)?, writer))
}

impl<'d, const ID: u8> Collector<'d, ID> {
    pub(crate) fn record<S: ?Sized>(
        &mut self,
        position: Position,
        plan: &reply::Plan<'_, S>,
    ) -> Result<(), crate::Error> {
        let Some((active, _)) = self.active.as_mut() else {
            return Ok(());
        };
        active
            .try_append(position, plan.message())
            .map_err(|error| match error {
                records::Full::Records(capacity) => {
                    crate::Error::GroupDiagnosticRecords { capacity }
                }
                records::Full::Bytes(error) => crate::Error::GroupDiagnosticBytes(error),
            })
    }

    pub(crate) fn resolve(&mut self, position: Position) -> Option<replies::GroupServer> {
        self.active.as_mut()?.0.set_first(position);
        Some(replies::GroupServer)
    }

    pub(crate) fn snapshot(
        token: &mut region::Token<region::Identity<'d, 1>>,
        owner: Owner<'_, 'd, ID>,
        arena: &Responses<'d, ID>,
    ) -> Ledger {
        let Some((active, debit)) = token.borrow_mut(&owner).active.take() else {
            return Ledger::empty();
        };
        arena.release(debit);
        Ledger {
            inner: active.freeze(),
        }
    }

    pub(crate) fn release(
        owner: Option<impl DerefMut<Target = State<'d, ID>>>,
        arena: &Responses<'d, ID>,
    ) {
        if let Some(mut owner) = owner
            && let Some((active, debit)) = owner.get_mut().active.take()
        {
            drop(active);
            arena.release(debit);
        }
    }

    pub(crate) fn diagnostic<'a>(
        tag: &'a Tag<'d, ID>,
        selected: &'a replies::Push<'_, '_, 'd, ID>,
    ) -> Option<(&'a State<'d, ID>, Position)> {
        match &tag.kind {
            Kind::Group(index) | Kind::Last(index) => {
                let Some(Kind::Sync(edge)) = selected.terminal_tag().map(Tag::kind) else {
                    unreachable!("terminal")
                };
                Some((edge, Position::Command(*index)))
            }
            Kind::Sync(edge) => Some((edge, Position::Sync)),
            _ => None,
        }
    }
}

/// An immutable snapshot of the diagnostics observed before group completion.
///
/// Its storage remains independent of the query and transaction borrow. A
/// timed-out group's later protocol drain cannot change this snapshot.
pub struct Ledger {
    inner: Option<Rows<Frozen>>,
}

impl Ledger {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = Diagnostic<'_>> {
        records::Batch::iter(self.inner.as_ref()).map(|(position, cursor)| Diagnostic {
            position,
            fields: server::Fields::read(cursor),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_none()
    }
}

const _: () = assert!(size_of::<Ledger>() == 3 * size_of::<usize>());
