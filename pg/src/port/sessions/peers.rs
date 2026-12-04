use crate::{
    port::{
        Disposition, Retirement,
        ready::{
            self,
            targets::{Generation, Sequence, Transaction},
        },
        replies,
        requests::{self, cancel::Key},
        sessions::Shared,
    },
    protocol,
};
use dope::{
    core::driver::{route::KeyTag, schedule::ready::Target},
    manifold::client::{close, conn},
};
use o3::{
    base::num::bounded,
    depot::{self, index::Initialized},
    mem,
};
use std::{
    cell,
    marker::PhantomData,
    mem::{MaybeUninit, align_of, size_of},
    num,
};

type Pending = bounded::raw::U32<0, { u32::MAX / 2 + 1 }>;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Sync {
    Synced,
    Automatic(num::NonZero<u32>),
    Explicit(num::NonZero<u32>),
}

#[derive(Clone, Copy)]
pub(crate) struct Bound<'d, const ID: u8> {
    pub(in crate::port) token: conn::Id<'d, KeyTag<ID>>,
    pub(in crate::port) ready: Target<'d>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::port) enum Lifecycle {
    Handshaking,
    Ready { access: Kind, receiving: bool },
    Closing { disposition: Disposition },
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::port) union Value {
    pub(in crate::port) empty: (),
    pub(in crate::port) sequence: Sequence,
    pub(in crate::port) generation: Generation,
    pub(in crate::port) failure: crate::Error,
}

impl Sync {
    pub(in crate::port) fn is_synced(self) -> bool {
        matches!(self, Sync::Synced)
    }

    pub(in crate::port) fn try_change(
        self,
        edge: requests::Boundary,
    ) -> Result<Option<Self>, crate::Error> {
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
    pub(in crate::port) bound: cell::Cell<MaybeUninit<Bound<'d, ID>>>,
    pub(in crate::port) phase: cell::Cell<Option<Lifecycle>>,
    pub(in crate::port) value: cell::UnsafeCell<Value>,
    pub(in crate::port) key: cell::UnsafeCell<mem::raw::Storage<Key>>,
    pub(in crate::port) sync: cell::Cell<Sync>,
    pub(in crate::port) batch: cell::Cell<replies::Batch>,
    pub(in crate::port) pending: cell::Cell<Pending>,
}

/// One connection proven ready to accept a PostgreSQL request.
pub struct Ready<'a, 'd, const ID: u8, S = ()> {
    pub(in crate::port) slot: &'a Slot<'d, ID>,
    pub(in crate::port) proof: PhantomData<S>,
}

#[must_use = "a PostgreSQL reply sync transition must be committed or discarded"]
pub(crate) struct Permit<'a, 'd, const ID: u8> {
    pub(in crate::port) ready: Ready<'a, 'd, ID>,
    /// None closes a batch on an already synced connection.
    pub(in crate::port) change: Option<Sync>,
    pub(in crate::port) current: replies::Batch,
}

impl<'a, 'd, const ID: u8, S> Ready<'a, 'd, ID, S> {
    pub(crate) fn connection(&self) -> conn::Id<'d, KeyTag<ID>> {
        // SAFETY: this Ready retains its initialized binding for this field copy.
        unsafe { (&*self.slot.bound.as_ptr()).assume_init_ref().token }
    }

    pub(in crate::port) fn commit_sync<P: ready::Policy>(
        &self,
        core: &Shared<'d, ID, P>,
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
        self.slot
            .pending
            .set(unsafe { bounded::raw::U32::from_proven(count) });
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

    pub(in crate::port) fn permit(self, change: Option<Sync>) -> Permit<'a, 'd, ID> {
        Permit {
            current: self.slot.batch.get(),
            change,
            ready: self,
        }
    }
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(in crate::port) fn try_retire(&self) -> Result<(), Retirement> {
        match self.phase.get() {
            Some(Lifecycle::Closing { .. }) => {
                self.phase.set(None);
                Ok(())
            }
            None => Ok(()),
            Some(Lifecycle::Handshaking) => Err(Retirement::Handshaking),
            Some(Lifecycle::Ready { access, .. }) => Err(match access {
                Kind::Shared => Retirement::Shared,
                Kind::Reserved => Retirement::Reserved,
                Kind::Held => Retirement::Held,
                Kind::Finalizing => Retirement::Finalizing,
                Kind::Draining => Retirement::Draining,
            }),
        }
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

    pub(in crate::port) fn set_access(&self, access: Kind) {
        self.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: self.is_receiving(),
        }));
    }

    pub(in crate::port) fn access_value(&self, kind: Kind) -> State {
        match kind {
            Kind::Shared => State::Shared,
            Kind::Reserved => {
                // SAFETY: Reserved publishes the generation initialized by commit.
                State::Reserved(unsafe { (*self.value.get()).generation })
            }
            Kind::Held => {
                // SAFETY: Held retains that same committed generation.
                State::Held(unsafe { (*self.value.get()).generation })
            }
            Kind::Finalizing => {
                // SAFETY: Finalizing retains that same committed generation.
                State::Finalizing(unsafe { (*self.value.get()).generation })
            }
            Kind::Draining => State::Draining,
        }
    }

    pub(in crate::port) fn start_close(&self, cause: &crate::Error, fate: Disposition) {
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

    pub(in crate::port) fn snapshot(&self) -> Option<(Bound<'d, ID>, Lifecycle)> {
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

    pub(crate) fn try_bind(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        ready: Target<'d>,
    ) -> Result<(), close::Reason> {
        if self.phase.get().is_some() {
            return Err(crate::error::resource_failure());
        }
        self.batch.set(replies::Batch::INITIAL);
        self.bound.set(MaybeUninit::new(Bound { token, ready }));
        self.phase.set(Some(Lifecycle::Handshaking));
        Ok(())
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
        unsafe { (*self.value.get()).sequence = Sequence::INITIAL };
        self.phase.set(Some(Lifecycle::Ready {
            access: Kind::Shared,
            receiving: false,
        }));
        Ok(())
    }

    pub(in crate::port) fn current(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<Bound<'d, ID>> {
        let (bound, _) = self.snapshot()?;
        (bound.token == token).then_some(bound)
    }

    pub(in crate::port) fn is_settled(&self) -> bool {
        self.pending.get().get() == 0 && self.sync.get().is_synced()
    }

    pub(crate) fn barriers(&self) -> usize {
        self.pending.get().into_usize() + usize::from(!self.sync.get().is_synced())
    }

    pub(in crate::port) fn auto_sync(&self) -> Option<Permit<'_, 'd, ID>> {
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
const _: () = {
    assert!(size_of::<Option<Sync>>() == size_of::<Sync>());
    assert!(size_of::<Slot<'static, 0>>() <= 16 * size_of::<usize>());
    assert!(size_of::<Permit<'static, 'static, 0>>() <= 7 * size_of::<usize>());
    assert!(size_of::<Ready<'static, 'static, 0>>() == size_of::<&()>());
};
impl<'a, 'd, const ID: u8> Permit<'a, 'd, ID> {
    pub(in crate::port) fn commit<P: ready::Policy>(
        self,
        core: &Shared<'d, ID, P>,
    ) -> Ready<'a, 'd, ID> {
        self.ready.commit_sync(core, self.change, self.current);
        self.ready
    }
}

impl<'a, 'd, const ID: u8> Ready<'a, 'd, ID> {
    pub(in crate::port) fn try_new<P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Self, crate::Error> {
        let slot = core.slot(token.lane()).ok_or(crate::Error::Closed)?;
        match slot.access(token) {
            Some(State::Draining) | None => Err(crate::Error::Closed),
            Some(_) => Ok(Ready {
                slot,
                proof: PhantomData,
            }),
        }
    }
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(crate) fn access(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<State> {
        self.current(token)?;
        match self.phase.get() {
            Some(Lifecycle::Ready { access, .. }) => Some(self.access_value(access)),
            _ => None,
        }
    }
}
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Kind {
    Shared,
    Reserved,
    Held,
    Finalizing,
    Draining,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum State {
    Shared,
    Reserved(Generation),
    Held(Generation),
    Finalizing(Generation),
    Draining,
}

const _: () = {
    assert!(size_of::<Sequence>() == size_of::<u64>());
    assert!(size_of::<Generation>() == size_of::<u64>());
    assert!(size_of::<Option<Transaction<'static, 0>>>() == size_of::<Transaction<'static, 0>>());
};

pub(crate) enum Settlement {
    Reusable,
    Lost,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Status {
    Idle,
    Transaction,
}

pub(crate) enum Readiness {
    Ready,
    Pending,
}

const _: () = assert!(size_of::<Status>() == size_of::<bool>());
const _: () = assert!(align_of::<Status>() == align_of::<bool>());
