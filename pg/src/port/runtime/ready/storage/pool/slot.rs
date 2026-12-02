use std::{cell, marker::PhantomData, mem::MaybeUninit, num};

use dope::{
    core::driver::{route::KeyTag, schedule::ready},
    manifold::client::conn,
};
use o3::base::num::bounded;
use o3::depot::{self, index::Initialized};
use o3::mem;

use crate::{
    api::{self, task::lease},
    port::{self, Disposition, Instance, Port, Retirement, pool::backend, replies, requests},
    protocol::{self, runtime::ready as selection},
};
use cartel_core::reply::order;

pub(crate) mod access;

type Pending = bounded::raw::U32<0, { u32::MAX / 2 + 1 }>;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Sync {
    Synced,
    Automatic(num::NonZero<u32>),
    Explicit(num::NonZero<u32>),
}

#[derive(Clone, Copy)]
pub(crate) struct Bound<'d, const ID: u8> {
    pub(super) token: conn::Id<'d, KeyTag<ID>>,
    pub(super) ready: ready::Target<'d>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::port) enum Lifecycle {
    Handshaking,
    Ready {
        access: access::Kind,
        receiving: bool,
    },
    Closing {
        disposition: Disposition,
    },
}

#[derive(Clone, Copy)]
#[repr(C)]
union Value {
    empty: (),
    sequence: access::Sequence,
    generation: access::Generation,
    failure: crate::Error,
}

impl Sync {
    fn try_change(self, edge: requests::Boundary) -> Result<Option<Self>, crate::Error> {
        use requests::Boundary::{Begin, Close, Commit, External, Group, Open, Required};

        match (self, edge) {
            (Self::Synced, Close | Required | Begin | Commit | Group) => Ok(None),
            (Self::Automatic(_), Close | Required | Begin | Commit) => Ok(Some(Self::Synced)),
            (Self::Automatic(depth) | Self::Explicit(depth), Group) => {
                Err(crate::Error::GroupOpen { depth })
            }
            (Self::Synced, Open) => Ok(Some(Self::Automatic(num::NonZero::<u32>::MIN))),
            (Self::Automatic(depth), Open) => {
                let depth = depth
                    .checked_add(1)
                    .ok_or(crate::Error::RequestDepthOverflow { depth })?;
                Ok(Some(Self::Automatic(depth)))
            }
            (Self::Synced, External) => Ok(Some(Self::Explicit(num::NonZero::<u32>::MIN))),
            (Self::Explicit(depth), Close | Required | Begin | Commit) => {
                Err(crate::Error::RequestCloseDuringCopy { depth })
            }
            (Self::Explicit(depth), Open) => Err(crate::Error::RequestOpenDuringCopy { depth }),
            (Self::Automatic(depth), External) => Err(crate::Error::CopyDuringPipeline { depth }),
            (Self::Explicit(depth), External) => Err(crate::Error::CopyAlreadyOpen { depth }),
        }
    }
}

pub(crate) struct Slot<'d, const ID: u8> {
    bound: cell::Cell<MaybeUninit<Bound<'d, ID>>>,
    phase: cell::Cell<Option<Lifecycle>>,
    value: cell::UnsafeCell<Value>,
    pub(super) key: cell::UnsafeCell<mem::raw::Storage<backend::Key>>,
    sync: cell::Cell<Sync>,
    batch: cell::Cell<replies::Batch>,
    pending: cell::Cell<Pending>,
}

/// One connection proven ready to accept a PostgreSQL request.
pub struct Ready<'a, 'd, const ID: u8, S = ()> {
    pub(in crate::port::runtime::ready::storage) slot: &'a Slot<'d, ID>,
    pub(in crate::port::runtime::ready::storage) proof: PhantomData<fn() -> S>,
}

#[must_use = "a PostgreSQL reply sync transition must be committed or discarded"]
pub(crate) struct Permit<'a, 'd, const ID: u8> {
    ready: Ready<'a, 'd, ID>,
    // None closes a batch on an already synced connection.
    change: Option<Sync>,
    current: replies::Batch,
}

impl<'a, 'd, const ID: u8, S> Ready<'a, 'd, ID, S> {
    pub(crate) fn connection(&self) -> conn::Id<'d, KeyTag<ID>> {
        // SAFETY: this Ready retains its initialized binding for this field copy.
        unsafe { (&*self.slot.bound.as_ptr()).assume_init_ref().token }
    }

    fn commit_sync<P: protocol::runtime::ready::Policy>(
        &self,
        core: &protocol::runtime::Shared<'d, ID, P>,
        change: Option<Sync>,
        batch: replies::Batch,
    ) {
        if let Some(change) = change {
            self.slot.sync.set(change);
            if !matches!(change, Sync::Synced) {
                return;
            }
        }
        self.slot.batch.set(batch.next());
        let count = self.slot.pending.get().get() + 1;
        // SAFETY: each future Sync retains a live order. Only the current
        // parsed Sync can outlive its orders, so the bounded count fits.
        self.slot.pending.set(unsafe { bounded::raw::U32::from_proven(count) });
        if change.is_some() {
            core.wake_ready();
        }
    }

    pub(crate) fn wake(self) {
        // SAFETY: copy the retained binding's wake target before calling it.
        let target = unsafe { (&*self.slot.bound.as_ptr()).assume_init_ref().ready };
        target.wake();
    }
}

impl<'a, 'd, const ID: u8> Ready<'a, 'd, ID> {
    pub(crate) fn try_finish(self) -> Result<Permit<'a, 'd, ID>, crate::Error> {
        match self.slot.sync.get() {
            Sync::Explicit(_) => {}
            Sync::Synced => return Err(crate::Error::CopyFinishWithoutStart),
            Sync::Automatic(depth) => {
                return Err(crate::Error::CopyFinishDuringPipeline { depth });
            }
        }
        Ok(self.permit(Some(Sync::Synced)))
    }

    fn permit(self, change: Option<Sync>) -> Permit<'a, 'd, ID> {
        Permit {
            current: self.slot.batch.get(),
            change,
            ready: self,
        }
    }
}

impl<'d, const ID: u8> Slot<'d, ID> {
    #[inline]
    pub(in crate::port) fn phase(&self) -> Option<Lifecycle> {
        self.phase.get()
    }

    pub(crate) fn is_receiving(&self) -> bool {
        matches!(
            self.phase.get(),
            Some(Lifecycle::Ready {
                receiving: true,
                ..
            })
        )
    }

    fn set_access(&self, access: access::Kind) {
        self.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: self.is_receiving(),
        }));
    }

    fn access_value(&self, kind: access::Kind) -> access::State {
        match kind {
            access::Kind::Shared => access::State::Shared,
            access::Kind::Reserved => {
                // SAFETY: Reserved publishes the generation initialized by commit.
                access::State::Reserved(unsafe { (*self.value.get()).generation })
            }
            access::Kind::Held => {
                // SAFETY: Held retains that same committed generation.
                access::State::Held(unsafe { (*self.value.get()).generation })
            }
            access::Kind::Finalizing => {
                // SAFETY: Finalizing retains that same committed generation.
                access::State::Finalizing(unsafe { (*self.value.get()).generation })
            }
            access::Kind::Draining => access::State::Draining,
        }
    }

    fn start_close(&self, cause: &crate::Error, fate: Disposition) {
        self.sync.set(Sync::Synced);
        self.pending.set(Pending::exact::<0>());
        // SAFETY: key borrows end within PID lookup or packet admission. Drop the
        // installed secret in its physical slot before publishing Closing.
        unsafe { *self.key.get() = mem::raw::Storage::new(()) };
        // SAFETY: no value loan survives this synchronous owner transition.
        unsafe { (*self.value.get()).failure = *cause };
        self.phase
            .set(Some(Lifecycle::Closing { disposition: fate }));
    }

    pub(super) fn snapshot(&self) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let phase = self.phase.get()?;
        // SAFETY: bind initializes the binding before publishing a live phase.
        // Retirement leaves it initialized until the next binding replaces it.
        Some((unsafe { self.bound.get().assume_init() }, phase))
    }

    pub(in crate::port) fn failure(
        proof: depot::raw::Proof<&Self, Initialized<crate::Error>>,
    ) -> crate::Error {
        // SAFETY: Closing is published only after its exact failure is initialized.
        unsafe { (*proof.into_inner().value.get()).failure }
    }

    pub(crate) fn is_synced(&self) -> bool {
        matches!(self.sync.get(), Sync::Synced)
    }

    pub(crate) fn new() -> Self {
        Self {
            bound: cell::Cell::new(MaybeUninit::uninit()),
            phase: cell::Cell::new(None),
            value: cell::UnsafeCell::new(Value { empty: () }),
            key: cell::UnsafeCell::new(mem::raw::Storage::new(())),
            sync: cell::Cell::new(Sync::Synced),
            batch: cell::Cell::new(replies::Batch::INITIAL),
            pending: cell::Cell::new(Pending::exact::<0>()),
        }
    }

    pub(crate) fn bind(&self, token: conn::Id<'d, KeyTag<ID>>, ready: ready::Target<'d>) -> bool {
        if self.phase.get().is_some() {
            return false;
        }
        self.batch.set(replies::Batch::INITIAL);
        self.bound.set(MaybeUninit::new(Bound { token, ready }));
        self.phase.set(Some(Lifecycle::Handshaking));
        true
    }

    pub(crate) fn try_ready(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<(), protocol::Reason> {
        if self.current(token).is_none()
            || !matches!(self.phase.get(), Some(Lifecycle::Handshaking))
        {
            return Err(protocol::Reason::PrepareReady);
        }
        // SAFETY: Handshaking has no value borrower; initialize before Ready publication.
        unsafe { (*self.value.get()).sequence = access::Sequence::INITIAL };
        self.phase.set(Some(Lifecycle::Ready {
            access: access::Kind::Shared,
            receiving: false,
        }));
        Ok(())
    }

    fn current(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<Bound<'d, ID>> {
        let (bound, _) = self.snapshot()?;
        (bound.token == token).then_some(bound)
    }

    pub(in crate::port) fn settled(&self) -> bool {
        self.pending.get().get() == 0 && self.is_synced()
    }

    pub(crate) fn barriers(&self) -> usize {
        self.pending.get().into_usize() + usize::from(!self.is_synced())
    }

    pub(super) fn try_settle(&self) -> Option<()> {
        let next = self.pending.get().get().checked_sub(1)?;
        // SAFETY: checked subtraction preserves the retained inclusive upper bound.
        self.pending.set(unsafe { bounded::raw::U32::from_proven(next) });
        Some(())
    }

    pub(in crate::port) fn automatic_sync(&self) -> Option<Permit<'_, 'd, ID>> {
        (matches!(self.phase.get(), Some(Lifecycle::Ready { .. }))
            && matches!(self.sync.get(), Sync::Automatic(_)))
        .then(|| {
            Ready {
                slot: self,
                proof: PhantomData,
            }
            .permit(Some(Sync::Synced))
        })
    }
}

impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID> {
    pub(crate) fn deactivate(
        &self,
        drain: conn::Retired<'d, KeyTag<ID>, protocol::logic::Session<'_, 'd, I, ID>>,
    ) {
        let token = drain.connection();
        self.shared.wake_all();
        let Some(slot) = self.shared.connection(token) else {
            return;
        };
        let phase = match slot.phase.get() {
            Some(Lifecycle::Closing { .. }) => {
                slot.phase.set(None);
                return;
            }
            Some(Lifecycle::Handshaking) => Retirement::Handshaking,
            Some(Lifecycle::Ready { access, .. }) => match access {
                access::Kind::Shared => Retirement::Shared,
                access::Kind::Reserved => Retirement::Reserved,
                access::Kind::Held => Retirement::Held,
                access::Kind::Finalizing => Retirement::Finalizing,
                access::Kind::Draining => Retirement::Draining,
            },
            None => return,
        };
        self.shared.fail(crate::Error::Retirement {
            slot: token.index(),
            phase,
        });
    }
}

impl<'d, const ID: u8, P: protocol::runtime::ready::Policy> protocol::runtime::Shared<'d, ID, P> {
    pub(in crate::port) fn slot(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.index.values().get(lane.slot().index().into_usize())
    }

    pub(crate) fn connection(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.slot(token.lane())
            .filter(|slot| slot.current(token).is_some())
    }

    #[inline(always)]
    pub(in crate::port) fn commit_sync<'a>(&self, permit: Permit<'a, 'd, ID>) -> Ready<'a, 'd, ID> {
        permit
            .ready
            .commit_sync(self, permit.change, permit.current);
        permit.ready
    }

    pub(in crate::port) fn ready(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Ready<'_, 'd, ID>, crate::Error> {
        let slot = self.slot(token.lane()).ok_or(crate::Error::Closed)?;
        match slot.access(token) {
            Some(access::State::Draining) | None => Err(crate::Error::Closed),
            Some(_) => Ok(Ready {
                slot,
                proof: PhantomData,
            }),
        }
    }

    pub(crate) fn abort_transaction<const FINAL: bool>(
        &self,
        conn: conn::Id<'d, KeyTag<ID>>,
        generation: access::Generation,
        cause: &crate::Error,
    ) {
        let Some(entry) = self.entry(conn.index().into_usize()) else {
            return;
        };
        let slot = entry.slot();
        match (FINAL, slot.access(conn)) {
            (true, Some(access::State::Finalizing(current)))
            | (false, Some(access::State::Reserved(current) | access::State::Held(current)))
                if current == generation => {}
            _ => return,
        }
        slot.start_close(cause, Disposition::Reconnect);
        entry.remove_transaction::<FINAL>(conn, generation);
        // SAFETY: the matching generation retains this initialized binding through close.
        let target = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().ready };
        target.wake();
    }

    pub(crate) fn wake_connection(&self, id: conn::Id<'d, KeyTag<ID>>) {
        if let Some(bound) = self.slot(id.lane()).and_then(|slot| slot.current(id)) {
            bound.ready.wake();
        }
    }

    pub(in crate::port) fn closing_failure(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<crate::Error> {
        let slot = self.connection(id)?;
        let Some(Lifecycle::Closing { .. }) = slot.phase.get() else {
            return None;
        };
        // SAFETY: the same live slot is Closing for this exact connection.
        Some(Slot::failure(unsafe { depot::raw::Proof::new(slot) }))
    }
}

impl<'d, const ID: u8, P: protocol::runtime::ready::Policy>
    protocol::runtime::ready::Entry<'_, 'd, ID, P>
{
    pub(in crate::port::runtime) fn close(
        self,
        id: conn::Id<'d, KeyTag<ID>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) -> Option<ready::Target<'d>> {
        let slot = self.slot();
        let bound = slot.current(id)?;
        let access = match slot.phase.get()? {
            Lifecycle::Closing { disposition } => {
                if fate == Disposition::Permanent {
                    // SAFETY: this arm retains the same initialized Closing failure.
                    *cause = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
                    if disposition == Disposition::Reconnect {
                        slot.phase
                            .set(Some(Lifecycle::Closing { disposition: fate }));
                    }
                }
                return Some(bound.ready);
            }
            Lifecycle::Handshaking => None,
            Lifecycle::Ready { access, .. } => Some(slot.access_value(access)),
        };
        slot.start_close(cause, fate);
        match access {
            Some(access) => self.remove_ready(id, access),
            None => self.core.wake_ready(),
        }
        Some(bound.ready)
    }
}

const _: () = {
    assert!(std::mem::size_of::<Option<Sync>>() == std::mem::size_of::<Sync>());
    assert!(std::mem::size_of::<Slot<'static, 0>>() <= 16 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Permit<'static, 'static, 0>>() <= 7 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Ready<'static, 'static, 0>>() == std::mem::size_of::<&()>());
};

pub trait Candidate<'p, 'd: 'p, const ID: u8, P: selection::Policy>: Sized {
    type State;
    fn ready(&self) -> &Ready<'p, 'd, ID, Self::State>;
    fn remaining<I: Instance<Policy = P>>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self>;
    fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth);
}

pub trait Route<'d, const ID: u8>: api::traits::sealed::Sealed + Copy {
    type Selected<'p, P: selection::Policy>: Candidate<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned: Route<'d, ID> + lease::Target<'d, ID>;
    const POOLED: bool;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>>;
    fn pin(self, selected: conn::Id<'d, KeyTag<ID>>) -> Self::Pinned;
}

pub(crate) mod raw {
    use super::*;
    use crate::{
        api::{self, task::lease},
        port::{
            Instance, Port,
            pool::slot,
            replies::{self, groups},
            requests,
        },
        protocol::runtime::ready,
        reply::{Error, Pressure},
    };
    use cartel_core::reply::{
        order,
        recv::{Accepted, attach},
    };
    use dope::core::executor::task::{self as fiber, wait};
    use o3::{
        base::cell::region,
        depot::arena::{self, pool::shared},
        mem::credit::fair,
    };
    use ready::storage::Order;
    use std::{
        convert::Infallible,
        mem::{self, MaybeUninit},
        pin::Pin,
        ptr,
        task::Poll,
    };

    pub(crate) trait Start<'p, 'd: 'p, const ID: u8, P: ready::Policy, R: Route<'d, ID>>:
        lease::Target<'d, ID>
    {
        type Step;
        type Rejected;
        const BEGIN: bool;
        fn prepare(selected: &R::Selected<'p, P>) -> Result<Self::Step, Self::Rejected>;
        fn discard<I: Instance<Policy = P>>(
            error: Self::Rejected,
            selected: R::Selected<'p, P>,
            port: &'p Port<'d, I, ID>,
            remaining: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
            token: &mut region::Token<region::Identity<'d>>,
        ) -> Option<R::Selected<'p, P>>;
        fn commit<I: Instance<Policy = P>>(
            origin: R,
            selected: R::Selected<'p, P>,
            step: Self::Step,
            port: &Port<'d, I, ID>,
            id: conn::Id<'d, KeyTag<ID>>,
            change: Option<slot::Sync>,
            batch: replies::Batch,
            depth: order::Depth,
            output: &mut MaybeUninit<Self>,
        );
    }

    pub trait Mode<'p, 'd: 'p, const N: usize> {
        type Observer;
        type Credit;
        const ACCEPTED: Accepted;
        fn release(observer: Self::Observer, _: replies::Orders<'p, 'd>) {
            drop(observer);
        }
        fn boundary(&self) -> requests::Boundary;
        fn credit(&mut self, lane: replies::Orders<'p, 'd>) -> Result<Self::Credit, attach::Error>;
        fn publish(
            self,
            observer: &mut MaybeUninit<Self::Observer>,
            batch: replies::Batch,
            boundary: requests::Boundary,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        );
        fn member(
            &self,
            _: usize,
            batch: replies::Batch,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        ) {
            tag.write(Some(replies::Tag::new(batch, self.boundary())));
        }
    }

    impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Candidate<'p, 'd, ID, P>
        for ready::Listed<'p, 'd, ID, P>
    {
        type State = access::Sequence;
        fn ready(&self) -> &slot::Ready<'p, 'd, ID, access::Sequence> {
            &self.ready
        }

        fn remaining<I: Instance<Policy = P>>(
            self,
            port: &'p Port<'d, I, ID>,
        ) -> impl Iterator<Item = Self> {
            let core = &port.shared;
            // Same original membership and rank; this is the first rejection.
            let (next, end) = unsafe { core.index.order.remaining(self.index, self.rank) };
            ready::Remaining { core, next, end }
        }

        fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth) {
            let ready::Listed { ready, index, rank } = self;
            if P::Order::RANKED {
                let load = depth.get() + ready.slot.barriers();
                unsafe { port.shared.index.order.reprioritize(index, rank, load) };
            }
            ready.wake();
        }
    }

    impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Candidate<'p, 'd, ID, P>
        for slot::Ready<'p, 'd, ID, access::Generation>
    {
        type State = access::Generation;
        fn ready(&self) -> &Self {
            self
        }
        fn remaining<I: Instance<Policy = P>>(
            self,
            _: &'p Port<'d, I, ID>,
        ) -> impl Iterator<Item = Self> {
            std::iter::empty()
        }
        fn publish<I: Instance<Policy = P>>(self, _: &Port<'d, I, ID>, _: order::Depth) {
            self.wake();
        }
    }

    impl<'d, const ID: u8> Route<'d, ID> for api::Pooled {
        type Selected<'p, P: ready::Policy>
            = ready::Listed<'p, 'd, ID, P>
        where
            'd: 'p;
        type Pinned = conn::Id<'d, KeyTag<ID>>;
        const POOLED: bool = true;
        fn select<'p, I: Instance>(
            self,
            port: &'p Port<'d, I, ID>,
        ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
            Ok(port.shared.pick())
        }
        fn pin(self, selected: Self::Pinned) -> Self::Pinned {
            selected
        }
    }

    impl<'d, const ID: u8> Route<'d, ID> for conn::Id<'d, KeyTag<ID>> {
        type Selected<'p, P: ready::Policy>
            = ready::Listed<'p, 'd, ID, P>
        where
            'd: 'p;
        type Pinned = Self;
        const POOLED: bool = false;
        fn select<'p, I: Instance>(
            self,
            port: &'p Port<'d, I, ID>,
        ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
            let core = &port.shared;
            let error = api::Target::new(self);
            let entry = core.entry(self.index().into_usize()).ok_or(error)?;
            let slot = entry.slot();
            let (bound, phase) = slot.snapshot().ok_or(error)?;
            if bound.token != self {
                return Err(error);
            }
            match phase {
                slot::Lifecycle::Ready {
                    access: access::Kind::Shared,
                    receiving,
                } => {
                    if receiving {
                        return Ok(None);
                    }
                    let Some(rank) = (unsafe { core.index.order.rank(entry.index) }) else {
                        return Ok(None);
                    };
                    Ok(Some(ready::Listed {
                        ready: slot::Ready {
                            slot,
                            proof: PhantomData,
                        },
                        index: entry.index,
                        rank,
                    }))
                }
                _ => Err(error),
            }
        }
        fn pin(self, _: Self) -> Self {
            self
        }
    }

    impl<'d, const ID: u8> Route<'d, ID> for access::Transaction<'d, ID> {
        type Selected<'p, P: ready::Policy>
            = slot::Ready<'p, 'd, ID, access::Generation>
        where
            'd: 'p;
        type Pinned = Self;
        const POOLED: bool = false;
        fn select<'p, I: Instance>(
            self,
            port: &'p Port<'d, I, ID>,
        ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
            let core = &port.shared;
            let error = api::Target::from(self);
            let entry = core.entry(self.conn.index().into_usize()).ok_or(error)?;
            let slot = entry.slot();
            let (bound, phase) = slot.snapshot().ok_or(error)?;
            if bound.token != self.conn {
                return Err(error);
            }
            match phase {
                slot::Lifecycle::Ready {
                    access: access::Kind::Held,
                    receiving,
                } => {
                    let current = unsafe { (*slot.value.get()).generation };
                    if current != self.generation {
                        return Err(error);
                    }
                    if receiving {
                        return Ok(None);
                    }
                    Ok(Some(slot::Ready {
                        slot,
                        proof: PhantomData,
                    }))
                }
                _ => Err(error),
            }
        }
        fn pin(self, _: conn::Id<'d, KeyTag<ID>>) -> Self {
            self
        }
    }

    impl<'p, 'd: 'p, const ID: u8, P: ready::Policy, R: Route<'d, ID>> Start<'p, 'd, ID, P, R>
        for conn::Id<'d, KeyTag<ID>>
    {
        type Step = ();
        type Rejected = Infallible;
        const BEGIN: bool = false;
        fn prepare(_: &R::Selected<'p, P>) -> Result<(), Infallible> {
            Ok(())
        }
        fn discard<I: Instance<Policy = P>>(
            error: Infallible,
            _: R::Selected<'p, P>,
            _: &'p Port<'d, I, ID>,
            _: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
            _: &mut region::Token<region::Identity<'d>>,
        ) -> Option<R::Selected<'p, P>> {
            match error {}
        }
        fn commit<I: Instance<Policy = P>>(
            _: R,
            selected: R::Selected<'p, P>,
            (): (),
            port: &Port<'d, I, ID>,
            id: Self,
            change: Option<slot::Sync>,
            batch: replies::Batch,
            depth: order::Depth,
            output: &mut MaybeUninit<Self>,
        ) {
            output.write(id);
            selected.ready().commit_sync(&port.shared, change, batch);
            selected.publish(port, depth);
        }
    }

    impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Start<'p, 'd, ID, P, api::Pooled>
        for access::Transaction<'d, ID>
    {
        type Step = access::Generation;
        type Rejected = ();
        const BEGIN: bool = true;
        fn prepare(selected: &ready::Listed<'p, 'd, ID, P>) -> Result<Self::Step, ()> {
            // Listed is the exact Shared slot, with no callback or yield before commit.
            unsafe { (*selected.ready.slot.value.get()).sequence }
                .next()
                .ok_or(())
        }
        fn discard<I: Instance<Policy = P>>(
            (): (),
            selected: ready::Listed<'p, 'd, ID, P>,
            port: &'p Port<'d, I, ID>,
            remaining: &mut Option<impl Iterator<Item = ready::Listed<'p, 'd, ID, P>>>,
            token: &mut region::Token<region::Identity<'d>>,
        ) -> Option<ready::Listed<'p, 'd, ID, P>> {
            let ready::Listed { ready, index, rank } = selected;
            let id = ready.connection();
            ready.slot.phase.set(Some(Lifecycle::Ready {
                access: access::Kind::Draining,
                receiving: false,
            }));
            unsafe { port.shared.index.order.remove(index, rank) };
            if ready.slot.settled() && port.lane(id.lane()).depth(token).get() == 0 {
                port.shared.reconnect(id, crate::Error::Closed);
            }
            match remaining {
                Some(cursor) => cursor.next(),
                None => port.shared.pick(),
            }
        }
        fn commit<I: Instance<Policy = P>>(
            _: api::Pooled,
            selected: ready::Listed<'p, 'd, ID, P>,
            generation: access::Generation,
            port: &Port<'d, I, ID>,
            conn: conn::Id<'d, KeyTag<ID>>,
            change: Option<slot::Sync>,
            batch: replies::Batch,
            _: order::Depth,
            output: &mut MaybeUninit<Self>,
        ) {
            let core = &port.shared;
            let ready::Listed { ready, index, rank } = selected;
            unsafe { (*ready.slot.value.get()).generation = generation };
            ready.slot.phase.set(Some(Lifecycle::Ready {
                access: access::Kind::Reserved,
                receiving: false,
            }));
            unsafe { core.index.order.remove(index, rank) };
            let blockers = &core.index.blockers;
            blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() + 1) });
            output.write(Self { conn, generation });
            ready.commit_sync(core, change, batch);
            ready.wake();
        }
    }

    impl<'p, 'd: 'p, const ID: u8, P: ready::Policy>
        Start<'p, 'd, ID, P, access::Transaction<'d, ID>> for access::Finalizing<'d, ID>
    {
        type Step = ();
        type Rejected = Infallible;
        const BEGIN: bool = false;
        fn prepare(_: &slot::Ready<'p, 'd, ID, access::Generation>) -> Result<(), Infallible> {
            Ok(())
        }
        fn discard<I: Instance<Policy = P>>(
            error: Infallible,
            _: slot::Ready<'p, 'd, ID, access::Generation>,
            _: &'p Port<'d, I, ID>,
            _: &mut Option<impl Iterator<Item = slot::Ready<'p, 'd, ID, access::Generation>>>,
            _: &mut region::Token<region::Identity<'d>>,
        ) -> Option<slot::Ready<'p, 'd, ID, access::Generation>> {
            match error {}
        }
        fn commit<I: Instance<Policy = P>>(
            origin: access::Transaction<'d, ID>,
            ready: slot::Ready<'p, 'd, ID, access::Generation>,
            (): (),
            port: &Port<'d, I, ID>,
            _: conn::Id<'d, KeyTag<ID>>,
            change: Option<slot::Sync>,
            batch: replies::Batch,
            _: order::Depth,
            output: &mut MaybeUninit<Self>,
        ) {
            let core = &port.shared;
            ready.slot.phase.set(Some(Lifecycle::Ready {
                access: access::Kind::Finalizing,
                receiving: false,
            }));
            let blockers = &core.index.blockers;
            blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
            output.write(access::Finalizing(origin));
            ready.commit_sync(core, change, batch);
            ready.wake();
        }
    }

    impl<'p, 'd: 'p, X: api::Sync> Mode<'p, 'd, 0> for PhantomData<fn() -> X> {
        type Observer = ();
        type Credit = ();
        const ACCEPTED: Accepted = X::ACCEPTED;
        fn boundary(&self) -> requests::Boundary {
            X::BOUNDARY
        }
        fn credit(&mut self, _: replies::Orders<'p, 'd>) -> Result<(), attach::Error> {
            Ok(())
        }
        fn publish(
            self,
            observer: &mut MaybeUninit<()>,
            batch: replies::Batch,
            boundary: requests::Boundary,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        ) {
            observer.write(());
            tag.write(Some(replies::Tag::new(batch, boundary)));
        }
    }

    impl<'p, 'd: 'p> Mode<'p, 'd, 0> for requests::Boundary {
        type Observer = ();
        type Credit = ();
        const ACCEPTED: Accepted = Accepted::Unit;
        fn boundary(&self) -> Self {
            *self
        }
        fn credit(&mut self, _: replies::Orders<'p, 'd>) -> Result<(), attach::Error> {
            Ok(())
        }
        fn publish(
            self,
            observer: &mut MaybeUninit<()>,
            batch: replies::Batch,
            _: requests::Boundary,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        ) {
            observer.write(());
            tag.write(Some(replies::Tag::new(batch, self)));
        }
    }

    impl<'p, 'd: 'p, const N: usize> Mode<'p, 'd, N>
        for arena::pool::raw::Unique<'p, shared::Resident<groups::State<'d>>, (), shared::Initialized>
    {
        type Observer = groups::Owner<'p, 'd>;
        type Credit = dope_fiber::reply::retain::Reservation<'p, 'd>;
        const ACCEPTED: Accepted = Accepted::Unit;
        fn release(observer: Self::Observer, lane: replies::Orders<'p, 'd>) {
            groups::Access::release(observer, lane);
        }
        fn boundary(&self) -> requests::Boundary {
            requests::Boundary::Group
        }
        fn credit(&mut self, lane: replies::Orders<'p, 'd>) -> Result<Self::Credit, attach::Error> {
            lane.try_reserve(self.get_mut().usage())
                .map_err(attach::Error::Payload)
        }
        fn publish(
            self,
            observer: &mut MaybeUninit<Self::Observer>,
            batch: replies::Batch,
            _: requests::Boundary,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        ) {
            let (observed, owner) = self.freeze_pair();
            observer.write(observed);
            tag.write(Some(replies::Tag {
                batch,
                kind: replies::Kind::Sync(owner.into_raw()),
            }));
        }
        fn member(
            &self,
            index: usize,
            batch: replies::Batch,
            tag: &mut MaybeUninit<Option<replies::Tag<'d>>>,
        ) {
            let group = ptr::NonNull::from(&**self);
            tag.write(Some(replies::Tag {
                batch,
                kind: if index + 1 == N {
                    replies::Kind::Last(index as u32, group)
                } else {
                    replies::Kind::Group(index as u32, group)
                },
            }));
        }
    }

    pub(crate) union Transfer<F, R> {
        pub(crate) encoded: mem::ManuallyDrop<F>,
        pub(crate) receiving: mem::ManuallyDrop<R>,
    }

    pub(crate) type Receiving<'p, 'd, T, O, const N: usize> = (
        T,
        O,
        [replies::Registration<'p, 'd>; N],
        replies::Registration<'p, 'd>,
    );

    /// # Safety
    /// This request owns its encoded field with no surviving field loans.
    /// Pending and rejection retain it; success installs Receiving in the same value.
    pub(crate) unsafe fn register<
        'target,
        'p: 'target,
        'd: 'p,
        I: Instance<Queries: 'd> + 'd,
        R: Route<'d, ID>,
        B: crate::schema::Wire,
        M: Mode<'p, 'd, N>,
        A: Start<'p, 'd, ID, I::Policy, R>,
        const ID: u8,
        const N: usize,
    >(
        port: &'p Port<'d, I, ID>,
        storage: &mut Transfer<
            (
                R,
                dope::manifold::network::connection::egress::NonEmpty<B>,
                M,
            ),
            Receiving<'p, 'd, A, M::Observer, N>,
        >,
        cx: &mut fiber::Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Poll<Result<(), Error<'d, ID>>> {
        let boundary = if A::BEGIN {
            requests::Boundary::Begin
        } else {
            unsafe { (&*storage.encoded).2.boundary() }
        };
        port.maintain(cx.work(), cx.region_token());
        let core = &port.shared;
        let error = 'failed: {
            if let Some(error) = core.failure() {
                break 'failed error;
            }
            let origin = unsafe { (&*storage.encoded).0 };
            let mut selected = match origin.select(port) {
                Ok(selected) => selected,
                Err(target) => break 'failed Error::Pinned(target),
            };
            let storage = ptr::from_mut(&mut *storage);
            let (origin, frame, mode) = unsafe { &mut *(*storage).encoded };
            let mut remaining = None;
            let mut pressure = None;
            'select: while let Some(view) = selected {
                'candidate: {
                    let ready = view.ready();
                    let sync = ready.slot.sync.get();
                    if A::BEGIN && matches!(sync, slot::Sync::Automatic(_))
                        || !A::BEGIN
                            && R::POOLED
                            && matches!(boundary, requests::Boundary::Group)
                            && !matches!(sync, slot::Sync::Synced)
                    {
                        break 'candidate;
                    }
                    let step = match A::prepare(&view) {
                        Ok(step) => step,
                        Err(error) => {
                            selected =
                                A::discard(error, view, port, &mut remaining, cx.region_token());
                            continue 'select;
                        }
                    };
                    let id = ready.connection();
                    let change = match sync.try_change(boundary) {
                        Ok(change) => change,
                        Err(error) => break 'failed error.into(),
                    };
                    let batch = ready.slot.batch.get();
                    let queue = port.request_lane(id);
                    let token = cx.region_token();
                    let cause = 'attempt: {
                        let reserved = match queue.reserve() {
                            Ok(reserved) => reserved,
                            Err(fair::Cause::Exhausted {
                                required,
                                available,
                                ..
                            }) => {
                                break 'attempt Pressure::Queue {
                                    queued: queue.weight(token),
                                    required,
                                    available,
                                };
                            }
                            Err(cause) => {
                                break 'failed crate::Error::RequestQueue {
                                    queued: queue.weight(token),
                                    cause,
                                }
                                .into();
                            }
                        };
                        let lane = port.lane(id.lane());
                        let rejected = 'reply: {
                            let credit = match mode.credit(lane) {
                                Ok(credit) => credit,
                                Err(cause) => break 'reply cause,
                            };
                            let mut vacancies = MaybeUninit::uninit();
                            let (commands, mut terminal, plan) =
                                match lane.reserve::<N>(token, &mut vacancies) {
                                    Ok(admitted) => admitted,
                                    Err(cause) => break 'reply cause,
                                };
                            // No fallible action, callback, suspension or request observation remains.
                            // Consume the original frame before writing any overlapping Receiving field.
                            let origin = *origin;
                            let mode = unsafe { ptr::read(mode) };
                            let frame = unsafe {
                                o3::mem::slot::raw::Vacant::new(
                                    &mut *ptr::from_mut(frame).cast::<MaybeUninit<
                                        dope::manifold::network::connection::egress::NonEmpty<B>,
                                    >>(
                                    ),
                                )
                                .assume_init()
                            };
                            reserved.push_from::<B, 1>(token, frame);
                            mem::forget(credit);
                            let output = unsafe {
                                ptr::addr_of_mut!((*storage).receiving).cast::<Receiving<
                                    'p,
                                    'd,
                                    A,
                                    M::Observer,
                                    N,
                                >>(
                                )
                            };
                            let observer = unsafe {
                                &mut *ptr::addr_of_mut!((*output).1)
                                    .cast::<MaybeUninit<M::Observer>>()
                            };
                            let destinations: &mut [MaybeUninit<replies::Registration<'p, 'd>>; N] =
                                unsafe { &mut *ptr::addr_of_mut!((*output).2).cast() };
                            let mut previous = None;
                            for (index, (mut vacant, destination)) in commands
                                .into_iter()
                                .zip(destinations.iter_mut())
                                .enumerate()
                            {
                                unsafe {
                                    let tag = lane.prepare(&mut vacant, [Accepted::First]);
                                    mode.member(index, batch, tag);
                                    lane.install::<N>(destination, vacant, &plan, &mut previous)
                                        .into_uninit();
                                }
                            }
                            unsafe {
                                let tag = lane.prepare(&mut terminal, [M::ACCEPTED]);
                                mode.publish(observer, batch, boundary, tag);
                                // SAFETY: the original N destinations were each installed above.
                                let commands = &*ptr::from_ref(destinations)
                                    .cast::<[replies::Registration<'p, 'd>; N]>();
                                lane.append(
                                    &mut *ptr::addr_of_mut!((*output).3).cast::<MaybeUninit<_>>(),
                                    terminal,
                                    plan,
                                    token,
                                    commands,
                                    previous,
                                )
                                .into_uninit();
                            }
                            let target = unsafe {
                                &mut *ptr::addr_of_mut!((*output).0).cast::<MaybeUninit<A>>()
                            };
                            A::commit(
                                origin,
                                view,
                                step,
                                port,
                                id,
                                change,
                                batch,
                                lane.depth(token),
                                target,
                            );
                            return Poll::Ready(Ok(()));
                        };
                        match rejected {
                            attach::Error::Full { len, capacity } => {
                                Pressure::Full { len, capacity }
                            }
                            attach::Error::Capacity {
                                lane,
                                cause:
                                    fair::Cause::Exhausted {
                                        axis,
                                        required,
                                        available,
                                    },
                            } => Pressure::Capacity {
                                lane,
                                axis,
                                required,
                                available,
                            },
                            cause => break 'failed crate::Error::Reply(cause).into(),
                        }
                    };
                    pressure = Some((cause, id));
                    if !R::POOLED || matches!(cause, Pressure::Full { .. }) {
                        break 'select;
                    }
                }
                selected = match &mut remaining {
                    None => remaining.insert(view.remaining(port)).next(),
                    Some(cursor) => cursor.next(),
                };
            }
            if A::BEGIN {
                waiter.unregister();
            }
            if pressure.is_none()
                && R::POOLED
                && let Some(count) = core.blocking()
            {
                break 'failed port.backpressure(count).into();
            }
            if A::BEGIN
                && let Some(error) = core.failure()
            {
                break 'failed error;
            }
            let registered = match pressure {
                Some((cause, conn)) => core
                    .signals
                    .egress
                    .try_register(waiter, cx)
                    .map_err(|error| Error::Admission { conn, cause, error }),
                None => core.try_register(waiter, cx).map_err(Error::Wait),
            };
            match registered {
                Ok(()) => return Poll::Pending,
                Err(error) => error,
            }
        };
        waiter.unregister();
        Poll::Ready(Err(error))
    }
}
