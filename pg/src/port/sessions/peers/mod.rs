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

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Sync {
    Synced,
    Automatic(num::NonZero<u32>),
}

#[derive(Clone, Copy)]
pub(crate) struct Bound<'d, const ID: u8> {
    pub(in crate::port) token: conn::Id<'d, KeyTag<ID>>,
    pub(in crate::port) ready: Target<'d>,
}

#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub(in crate::port) batch: replies::Batch,
    pending: u32,
    pub(in crate::port) sync: Sync,
}

#[derive(Clone, Copy)]
pub(crate) enum Lifecycle {
    Handshaking,
    Ready {
        access: Kind,
        receiving: bool,
        window: Window,
    },
    Closing {
        disposition: Disposition,
        cause: crate::Error,
    },
}

impl Sync {
    pub(in crate::port) fn try_change(
        self,
        edge: requests::Boundary,
    ) -> Result<Option<Self>, crate::Error> {
        use requests::Boundary::{Begin, Close, Commit, Group, Open, Required};

        match (self, edge) {
            (Self::Synced, Close | Required | Begin | Commit | Group) => Ok(None),
            (Self::Automatic(_), Close | Required | Begin | Commit) => Ok(Some(Self::Synced)),
            (Self::Automatic(depth), Group) => Err(crate::Error::GroupOpen { depth }),
            (Self::Synced, Open) => Ok(Some(Self::Automatic(num::NonZero::<u32>::MIN))),
            (Self::Automatic(depth), Open) => {
                let depth = depth
                    .checked_add(1)
                    .ok_or(crate::Error::RequestDepthOverflow { depth })?;
                Ok(Some(Self::Automatic(depth)))
            }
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
        self.slot.live().0.token
    }

    pub(crate) fn wake(self) {
        self.slot.live().0.ready.wake();
    }
}

const _: () = {
    assert!(size_of::<Option<Sync>>() == size_of::<u64>());
    assert!(size_of::<Slot<'static, 0>>() <= 16 * size_of::<usize>());
    assert!(size_of::<Permit<'static, 'static, 0>>() <= 7 * size_of::<usize>());
    assert!(size_of::<Ready<'static, 'static, 0>>() == size_of::<&()>());
};
impl<'a, 'd, const ID: u8, S> Permit<'a, 'd, ID, S> {
    pub(in crate::port) fn commit<P: ready::Policy>(
        self,
        core: &Shared<'d, ID, P>,
    ) -> Ready<'a, 'd, ID, S> {
        let mut current = self.ready.slot.live();
        let Lifecycle::Ready { window, .. } = &mut current.1 else {
            unreachable!("publish")
        };
        if let Some(change) = self.change {
            window.sync = change;
        }
        if !matches!(self.change, Some(Sync::Automatic(_))) {
            window.batch = self.current.next();
            window.pending += 1;
        }
        self.ready.slot.phase.set(Some(current));
        if matches!(self.change, Some(Sync::Synced)) {
            core.signals().wake_ready();
        }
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

const _: () = {
    assert!(size_of::<Sequence>() == size_of::<u64>());
    assert!(size_of::<Generation>() == size_of::<u64>());
    assert!(size_of::<Option<Transaction<'static, 0>>>() == size_of::<Transaction<'static, 0>>());
};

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
