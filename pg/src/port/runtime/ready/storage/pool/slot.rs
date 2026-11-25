use std::{cell, mem::MaybeUninit, num};

use dope::{
    core::driver::{route::KeyTag, schedule::ready},
    manifold::client::{conn, session::turns},
};
use o3::base::num::bounded;
use o3::depot::{self, index::Initialized};
use o3::mem::slot::Storage;

use crate::{
    port::{self, Disposition, Retirement, pool::backend, replies, requests},
    protocol,
};

pub(crate) mod access;

type Pending = bounded::U32<0, { u32::MAX / 2 + 1 }>;

#[derive(Clone, Copy, Eq, PartialEq)]
enum Sync {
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
    pub(super) key: cell::UnsafeCell<Storage<backend::Key>>,
    sync: cell::Cell<Sync>,
    batch: cell::Cell<replies::Batch>,
    pending: cell::Cell<Pending>,
}

/// One connection proven ready to accept a PostgreSQL request.
pub(crate) struct Ready<'a, 'd, const ID: u8> {
    slot: &'a Slot<'d, ID>,
}

#[must_use = "a PostgreSQL reply sync transition must be committed or discarded"]
pub(crate) struct Permit<'a, 'd, const ID: u8> {
    ready: Ready<'a, 'd, ID>,
    // None closes a batch on an already synced connection.
    change: Option<Sync>,
    current: replies::Batch,
}

impl<'a, 'd, const ID: u8> Permit<'a, 'd, ID> {
    pub(crate) const fn batch(&self) -> replies::Batch {
        self.current
    }
}

impl<'a, 'd, const ID: u8> Ready<'a, 'd, ID> {
    pub(crate) const fn reborrow(&self) -> Self {
        Self { slot: self.slot }
    }

    pub(crate) fn listed<P: protocol::runtime::ready::Policy>(
        listed: &protocol::runtime::ready::Listed<'a, 'd, ID, P>,
    ) -> Self {
        Self {
            slot: listed.slot(),
        }
    }

    pub(crate) fn reserved(proof: &access::Reservation<'a, 'd, ID>) -> Self {
        Self { slot: proof.slot }
    }

    fn binding(&self) -> Bound<'d, ID> {
        // SAFETY: every Ready constructor retains its original initialized binding.
        Slot::bound(unsafe { depot::raw::Proof::new(self.slot) })
    }

    pub(crate) fn connection(&self) -> conn::Id<'d, KeyTag<ID>> {
        self.binding().token
    }

    pub(crate) fn try_reply(
        self,
        boundary: requests::Boundary,
    ) -> Result<Permit<'a, 'd, ID>, crate::Error> {
        let change = self.slot.sync.get().try_change(boundary)?;
        Ok(self.permit(change))
    }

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

    pub(crate) fn wake(self) {
        self.binding().ready.wake();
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
        unsafe { *self.key.get() = Storage::new(()) };
        // SAFETY: no value loan survives this synchronous owner transition.
        unsafe { (*self.value.get()).failure = *cause };
        self.phase.set(Some(Lifecycle::Closing { disposition: fate }));
    }

    pub(super) fn snapshot(&self) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let phase = self.phase.get()?;
        // SAFETY: bind initializes the binding before publishing a live phase.
        // Retirement leaves it initialized until the next binding replaces it.
        Some((unsafe { self.bound.get().assume_init() }, phase))
    }

    fn bound(proof: depot::raw::Proof<&Self, Initialized<Bound<'d, ID>>>) -> Bound<'d, ID> {
        // SAFETY: the synchronous Ready proof retains this exact initialized binding.
        unsafe { proof.into_inner().bound.get().assume_init() }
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

    pub(crate) fn can_begin(&self) -> bool {
        !matches!(self.sync.get(), Sync::Automatic(_))
    }

    pub(crate) fn new() -> Self {
        Self {
            bound: cell::Cell::new(MaybeUninit::uninit()),
            phase: cell::Cell::new(None),
            value: cell::UnsafeCell::new(Value { empty: () }),
            key: cell::UnsafeCell::new(Storage::new(())),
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

    pub(crate) fn select(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        generation: Option<access::Generation>,
    ) -> Option<Ready<'_, 'd, ID>> {
        match (self.access(token)?, generation) {
            (access::State::Shared, None) => Some(Ready { slot: self }),
            (access::State::Held(current), Some(generation)) if current == generation => {
                Some(Ready { slot: self })
            }
            _ => None,
        }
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
        self.pending.set(unsafe { bounded::raw::u32(next) });
        Some(())
    }

    pub(in crate::port) fn automatic_sync(&self) -> Option<Permit<'_, 'd, ID>> {
        (matches!(self.phase.get(), Some(Lifecycle::Ready { .. }))
            && matches!(self.sync.get(), Sync::Automatic(_)))
        .then(|| Ready { slot: self }.permit(Some(Sync::Synced)))
    }
}

impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID>
{
    pub(crate) fn deactivate(
        &self,
        drain: turns::Drained<
            'd,
            KeyTag<ID>,
            protocol::logic::Owner<'_, 'd, I, ID>,
        >,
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

    pub(crate) fn connection(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<&Slot<'d, ID>> {
        self.slot(token.lane())
            .filter(|slot| slot.current(token).is_some())
    }

    #[inline(always)]
    pub(in crate::port) fn commit_sync<'a>(&self, permit: Permit<'a, 'd, ID>) -> Ready<'a, 'd, ID> {
        let slot = permit.ready.slot;
        if let Some(change) = permit.change {
            slot.sync.set(change);
            if !matches!(change, Sync::Synced) {
                return permit.ready;
            }
        }
        slot.batch.set(permit.current.next());
        let count = slot.pending.get().get() + 1;
        // SAFETY: each future Sync retains a live order. Only the current
        // parsed Sync can outlive its orders, so the bounded count fits.
        slot.pending.set(unsafe { bounded::raw::u32(count) });
        if permit.change.is_some() {
            self.wake_ready();
        }
        permit.ready
    }

    pub(in crate::port) fn ready(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Ready<'_, 'd, ID>, crate::Error> {
        let slot = self.slot(token.lane()).ok_or(crate::Error::Closed)?;
        match slot.access(token) {
            Some(access::State::Draining) | None => Err(crate::Error::Closed),
            Some(_) => Ok(Ready { slot }),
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
        // SAFETY: the matching Ready generation keeps its binding throughout synchronous close.
        Slot::bound(unsafe { depot::raw::Proof::new(slot) })
            .ready
            .wake();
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
                        slot.phase.set(Some(Lifecycle::Closing { disposition: fate }));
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
