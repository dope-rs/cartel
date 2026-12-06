use crate::port::{
    Disposition,
    ready::{
        self,
        targets::{Generation, Sequence, Transaction},
    },
    replies, requests,
    sessions::Shared,
};
use dope::{
    core::driver::{route::KeyTag, schedule::ready::Target},
    manifold::client::conn,
};
use std::{
    marker::PhantomData,
    mem::{align_of, size_of},
    num,
};

mod sealed;
pub(crate) use sealed::slot::Slot;
use sealed::slot::{binding, publish};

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
pub(crate) enum Lifecycle {
    Handshaking,
    Ready { access: Kind, receiving: bool },
    Closing { disposition: Disposition },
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

/// One connection proven ready to accept a PostgreSQL request.
pub struct Ready<'a, 'd, const ID: u8, S = ()> {
    pub(in crate::port) slot: &'a Slot<'d, ID>,
    pub(in crate::port) proof: PhantomData<S>,
}

#[must_use = "a PostgreSQL reply sync transition must be committed or discarded"]
pub(crate) struct Permit<'a, 'd, const ID: u8, S = ()> {
    pub(in crate::port) ready: Ready<'a, 'd, ID, S>,
    /// None closes a batch on an already synced connection.
    pub(in crate::port) change: Option<Sync>,
    pub(in crate::port) current: replies::Batch,
}

impl<'a, 'd, const ID: u8, S> Ready<'a, 'd, ID, S> {
    pub(crate) fn connection(&self) -> conn::Id<'d, KeyTag<ID>> {
        binding(self).token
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
        publish(self.slot, batch);
        if change.is_some() {
            core.wake_ready();
        }
    }

    pub(crate) fn wake(self) {
        binding(&self).ready.wake();
    }
    pub(in crate::port) fn permit(self, change: Option<Sync>) -> Permit<'a, 'd, ID, S> {
        Permit {
            current: self.slot.batch.get(),
            change,
            ready: self,
        }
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
    pub(in crate::port) fn try_new<P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Self, crate::Error> {
        let slot = core.slot(token.lane()).ok_or(crate::Error::Closed)?;
        match slot.access(token) {
            Some((Kind::Draining, _)) | None => Err(crate::Error::Closed),
            Some(_) => Ok(Ready {
                slot,
                proof: PhantomData,
            }),
        }
    }
}

const _: () = {
    assert!(size_of::<Option<Sync>>() == size_of::<Sync>());
    assert!(size_of::<Slot<'static, 0>>() <= 16 * size_of::<usize>());
    assert!(size_of::<Permit<'static, 'static, 0>>() <= 7 * size_of::<usize>());
    assert!(size_of::<Ready<'static, 'static, 0>>() == size_of::<&()>());
};
impl<'a, 'd, const ID: u8, S> Permit<'a, 'd, ID, S> {
    pub(in crate::port) fn commit<P: ready::Policy>(
        self,
        core: &Shared<'d, ID, P>,
    ) -> Ready<'a, 'd, ID, S> {
        self.ready.commit_sync(core, self.change, self.current);
        self.ready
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
