use crate::port::{
    Disposition,
    ready::{
        self,
        targets::{Generation, Sequence, Transaction},
    },
    replies,
    requests::cancel::Key,
    sessions::{
        Shared,
        peers::{Bound, Kind, Lifecycle, Permit, Ready, Sync},
    },
};
use dope::{
    core::{
        driver::{route::KeyTag, schedule::ready::Target},
        executor::task::wait,
    },
    manifold::client::{close, conn},
};
use o3::{
    base::num::bounded,
    depot::{self, index::Initialized},
    mem,
};
use std::{cell, marker::PhantomData, mem::MaybeUninit};

type Pending = bounded::raw::U32<0, { u32::MAX / 2 + 1 }>;

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::port) union Value {
    pub(in crate::port) empty: (),
    pub(in crate::port) sequence: Sequence,
    pub(in crate::port) generation: Generation,
    pub(in crate::port) failure: crate::Error,
}

pub(crate) struct Slot<'d, const ID: u8> {
    pub(in crate::port) waiter: wait::Slot<'d>,
    pub(in crate::port) bound: cell::Cell<MaybeUninit<Bound<'d, ID>>>,
    pub(in crate::port) phase: cell::Cell<Option<Lifecycle>>,
    pub(in crate::port) value: cell::UnsafeCell<Value>,
    pub(in crate::port) key: cell::UnsafeCell<mem::raw::Storage<Key>>,
    pub(in crate::port) sync: cell::Cell<Sync>,
    pub(in crate::port) batch: cell::Cell<replies::Batch>,
    pub(in crate::port) pending: cell::Cell<Pending>,
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(in crate::port) fn set_access(&self, access: Kind, recv: bool) {
        self.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: recv,
        }));
    }

    pub(crate) fn new() -> Self {
        Self {
            waiter: wait::Slot::new(),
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

    pub(in crate::port) fn current(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let (bound, phase) = self.snapshot()?;
        (bound.token == token).then_some((bound, phase))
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

    pub(crate) fn access(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<(Kind, bool)> {
        let (bound, phase) = self.snapshot()?;
        let Lifecycle::Ready {
            access,
            receiving: recv,
        } = phase
        else {
            return None;
        };
        (bound.token == token).then_some((access, recv))
    }

    pub(in crate::port) fn owner<const FINAL: bool>(
        &self,
        target: &Transaction<'d, ID>,
    ) -> Option<(Bound<'d, ID>, Kind, bool)> {
        let (
            bound,
            Lifecycle::Ready {
                access,
                receiving: recv,
            },
        ) = self.current(target.conn)?
        else {
            return None;
        };
        (matches!(
            (FINAL, access),
            (true, Kind::Finalizing) | (false, Kind::Reserved | Kind::Held)
        ) && generation(self) == target.generation)
            .then_some((bound, access, recv))
    }

    pub(in crate::port) fn held(&self, tx: Transaction<'d, ID>) -> Option<bool> {
        let (Kind::Held, recv) = self.access(tx.conn)? else {
            return None;
        };
        (generation(self) == tx.generation).then_some(recv)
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
    pub(in crate::port) fn close_error<P: ready::Policy>(
        shared: &Shared<'d, ID, P>,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<crate::Error> {
        let (slot, Lifecycle::Closing { .. }) = shared.connection(id)? else {
            return None;
        };
        // SAFETY: this slot is Closing for the same live connection.
        Some(Self::failure(unsafe { depot::raw::Proof::new(slot) }))
    }
}

pub(in crate::port::sessions::peers) fn binding<'a, 'd, const ID: u8, S>(
    ready: &'a Ready<'_, 'd, ID, S>,
) -> &'a Bound<'d, ID> {
    // SAFETY: each caller copies its field before any wake or slot transition.
    unsafe { (&*ready.slot.bound.as_ptr()).assume_init_ref() }
}

pub(in crate::port::sessions::peers) fn publish<const ID: u8>(
    slot: &Slot<'_, ID>,
    batch: replies::Batch,
) {
    slot.batch.set(batch.next());
    let count = slot.pending.get().get() + 1;
    // SAFETY: each future Sync retains a live order. Only the parsed Sync can outlive its orders.
    slot.pending.set(unsafe { Pending::from_proven(count) });
}

fn generation<const ID: u8>(slot: &Slot<'_, ID>) -> Generation {
    // SAFETY: only the unchanged Reserved, Held or Finalizing branches call this function.
    unsafe { (*slot.value.get()).generation }
}
